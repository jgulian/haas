//! The HTTP API that users reach HaaS through.

use std::{net::SocketAddr, sync::Arc};

use axum::{
    Json, Router,
    extract::State,
    http::StatusCode,
    routing::{get, post},
};
use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;

use crate::coordinator::{Coordinator, Instance};

/// The room a new session's workspace needs. They're `u32` so any room a request sends fits in the
/// database's `BIGINT` columns.
#[derive(Deserialize)]
struct CreateSessionRequest {
    memory_gbs: u32,
    cpus: u32,
}

#[derive(Serialize)]
struct CreateSessionResponse {
    session: u64,
}

/// Serves the API on `address`, with one coordinator that every request shares. It never returns.
pub(crate) async fn serve(address: SocketAddr) {
    let coordinator = Arc::new(Coordinator::from_env().await);
    let listener = TcpListener::bind(address)
        .await
        .expect("The API address is free");
    let router = Router::new()
        .route("/", get(hello))
        .route("/sessions", post(create_session))
        .with_state(coordinator);

    axum::serve(listener, router)
        .await
        .expect("The API server runs until the process ends");
}

async fn hello() -> &'static str {
    "Hello, world!"
}

/// Creates a session with its workspace and one agent. It's a 500 when the workspace ends before
/// the agent attaches, which happens when a workspace worker takes it and it can't start.
async fn create_session(
    State(coordinator): State<Arc<Coordinator>>,
    Json(request): Json<CreateSessionRequest>,
) -> Result<Json<CreateSessionResponse>, StatusCode> {
    let workspace = Instance::Workspace {
        memory_gbs: request.memory_gbs.into(),
        cpus: request.cpus.into(),
    };
    let session = coordinator
        .attach_instance(None, workspace)
        .await
        .expect("A new session always takes its first instance");

    let agent = coordinator
        .attach_instance(Some(session), Instance::Agent)
        .await;
    if agent.is_none() {
        return Err(StatusCode::INTERNAL_SERVER_ERROR);
    }

    Ok(Json(CreateSessionResponse { session }))
}
