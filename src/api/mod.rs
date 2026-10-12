//! The HTTP API and websocket clients use: they create and delete workspaces and threads, send
//! messages and interrupts, follow thread logs, answer model and client requests, and move
//! files into and out of a thread's workspace. It
//! reads and writes only the database and the file store, so any number of API processes can
//! serve one database. Start at [`router`]; `responder` holds the websocket.

mod error;
mod files;
mod responder;
mod threads;
mod workspaces;

use std::{future::Future, net::SocketAddr, sync::Arc};

use anyhow::{Context, Result};
use axum::{
    Router,
    extract::{DefaultBodyLimit, FromRef},
    routing::{delete, get, post},
};
use tokio::net::TcpListener;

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
        .route("/responder", get(responder::Responder::connect))
        // Archives are as large as the client's workspace.
        .layer(DefaultBodyLimit::disable())
        .with_state(Services {
            database,
            file_store,
        })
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
