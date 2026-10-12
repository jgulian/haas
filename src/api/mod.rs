//! The HTTP API and websocket clients use: they create and delete workspaces and threads, send
//! messages and interrupts, follow thread logs, answer model and client requests, and move
//! files into and out of a thread's workspace. It
//! reads and writes only the database and the file store, so any number of API processes can
//! serve one database. Start at [`router`]; `responder` holds the websocket, and [`ApiDoc`]
//! derives the OpenAPI description from the handlers and their types.

mod error;
mod files;
mod responder;
mod threads;
mod workspaces;

#[cfg(test)]
mod tests;

use std::{future::Future, net::SocketAddr, sync::Arc};

use anyhow::{Context, Result};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, FromRef},
    routing::{delete, get, post},
};
use tokio::net::TcpListener;
use utoipa::{Modify, OpenApi, openapi};

use crate::{database::Database, file_store::FileStore};

/// The API's flags. They carry an `api-` prefix so every unit's flags fit in one command.
#[derive(Debug, clap::Args)]
pub struct ApiArgs {
    /// The address the API listens on.
    #[arg(long, env = "HAAS_API_LISTEN", default_value = "127.0.0.1:8787")]
    pub api_listen: SocketAddr,
}

/// Axum's router state. Handlers never take it whole: each extracts only the services it uses
/// through [`FromRef`], so their signatures still name every service they touch.
///
/// Note: bundling services into one struct breaks the rule that each service is passed on its
/// own. It is excused here because axum allows a router only one state type.
#[derive(Clone)]
struct Services {
    database: Database,
    file_store: Arc<dyn FileStore>,
}

impl FromRef<Services> for Database {
    fn from_ref(services: &Services) -> Self {
        services.database.clone()
    }
}

impl FromRef<Services> for Arc<dyn FileStore> {
    fn from_ref(services: &Services) -> Self {
        services.file_store.clone()
    }
}

/// Every API route, for serving alone or merged with other units' routes.
pub fn router(database: Database, file_store: Arc<dyn FileStore>) -> Router {
    Router::new()
        .route("/workspaces", post(workspaces::create))
        .route("/workspaces/{id}", delete(workspaces::delete))
        .route("/workspaces/{id}/usage", get(workspaces::usage))
        .route("/threads", post(threads::create))
        .route("/threads/{id}", delete(threads::delete))
        .route("/threads/{id}/messages", post(threads::send))
        .route("/threads/{id}/interrupt", post(threads::interrupt))
        .route("/threads/{id}/log", get(threads::log))
        .route("/threads/{id}/workspace", post(threads::workspace))
        .route("/files", post(files::upload))
        .route("/files/{id}", get(files::download))
        .route("/responder", get(responder::connect))
        .route("/openapi.json", get(|| async { Json(ApiDoc::openapi()) }))
        // Archives are as large as the client's workspace.
        .layer(DefaultBodyLimit::disable())
        .with_state(Services {
            database,
            file_store,
        })
}

/// The API's OpenAPI description, served at `/openapi.json`. `tests/fixtures/openapi.json` pins
/// it, and the SDKs' wire types are generated from that file. The responder websocket's messages
/// are its `ClientMessage` and `ServerMessage` schemas.
#[derive(OpenApi)]
#[openapi(
    info(
        title = "OpenHaaS API",
        description = "Persistent harness threads on workspace VMs."
    ),
    paths(
        workspaces::create,
        workspaces::usage,
        workspaces::delete,
        threads::create,
        threads::delete,
        threads::send,
        threads::interrupt,
        threads::log,
        threads::workspace,
        files::upload,
        files::download,
        responder::connect,
    ),
    components(schemas(responder::ClientMessage, responder::ServerMessage)),
    modifiers(&ApiDoc)
)]
struct ApiDoc;

/// Drops the license utoipa reads from `Cargo.toml`, which names none.
impl Modify for ApiDoc {
    fn modify(&self, description: &mut openapi::OpenApi) {
        description.info.license = None;
    }
}

/// Serves the API on `listen` until `shutdown` completes. Requests still running are
/// dropped: each write is one transaction, and clients retry with idempotency keys.
///
/// # Errors
/// - The address can't be bound, serving fails, or `shutdown` fails.
pub async fn run(
    listen: SocketAddr,
    database: Database,
    file_store: Arc<dyn FileStore>,
    shutdown: impl Future<Output = Result<()>>,
) -> Result<()> {
    let listener = TcpListener::bind(listen)
        .await
        .with_context(|| format!("Listen on {listen}"))?;
    tokio::select! {
        served = axum::serve(listener, router(database, file_store)) => served?,
        stopped = shutdown => stopped?,
    }

    Ok(())
}
