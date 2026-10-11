//! The HTTP API and websocket clients use: they create and delete workspaces and threads, send
//! messages and interrupts, follow thread logs, answer model and client requests, and move
//! files into and out of a thread's workspace. It
//! reads and writes only the database and the file store, so any number of API processes can
//! serve one database. Start at [`ApiConfig::router`]; `responder` holds the websocket.

mod error;
mod files;
mod responder;
mod threads;
mod workspaces;

use std::{future::Future, net::SocketAddr};

use anyhow::{Context, Result};
use axum::{
    Router,
    extract::DefaultBodyLimit,
    routing::{delete, get, post},
};
use tokio::net::TcpListener;

use crate::service::Shared;

/// The API's flags. They carry an `api-` prefix so every unit's flags fit in one command.
#[derive(Debug, clap::Args)]
pub struct ApiArgs {
    /// The address the API listens on.
    #[arg(long, env = "HAAS_API_LISTEN", default_value = "127.0.0.1:8787")]
    api_listen: SocketAddr,
}

pub struct ApiConfig {
    pub shared: Shared,
    pub listen: SocketAddr,
}

impl ApiConfig {
    pub fn new(shared: Shared, args: ApiArgs) -> Self {
        Self {
            shared,
            listen: args.api_listen,
        }
    }

    /// Every API route, for serving alone or merged with other units' routes.
    pub fn router(&self) -> Router {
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
            .with_state(self.shared.clone())
    }
}

/// Serves the API on `config.listen` until `shutdown` completes. Requests still running are
/// dropped: each write is one transaction, and clients retry with idempotency keys.
///
/// # Errors
/// - The address can't be bound, serving fails, or `shutdown` fails.
pub async fn run(config: ApiConfig, shutdown: impl Future<Output = Result<()>>) -> Result<()> {
    let listener = TcpListener::bind(config.listen)
        .await
        .with_context(|| format!("Listen on {}", config.listen))?;
    tokio::select! {
        served = axum::serve(listener, config.router()) => served?,
        stopped = shutdown => stopped?,
    }

    Ok(())
}
