//! The HTTP API that users reach HaaS through.

mod create_session;
mod send_message;

use std::{collections::HashMap, net::SocketAddr, sync::Arc};

use axum::{
    Router,
    extract::FromRef,
    routing::{get, post},
};
use tokio::{net::TcpListener, sync::Mutex};

use create_session::create_session;
use send_message::send_message;

use crate::{
    coordinator::Coordinator,
    service::tunnel::Tunnel,
    storage::database::{self, Database},
};

pub(crate) const API_STREAM: &str = "api";

type AgentTunnels = Arc<Mutex<HashMap<i64, Arc<Tunnel>>>>;

/// What every request shares: the coordinator's tables through `database`, the coordinator
/// itself for opening a tunnel to a session's agent, and the tunnels it has opened. A handler takes
/// only the ones it uses.
#[derive(Clone)]
struct ApiState {
    database: Arc<Database>,
    coordinator: Arc<Coordinator>,
    agents: AgentTunnels,
}

impl FromRef<ApiState> for Arc<Database> {
    fn from_ref(state: &ApiState) -> Arc<Database> {
        state.database.clone()
    }
}

impl FromRef<ApiState> for Arc<Coordinator> {
    fn from_ref(state: &ApiState) -> Arc<Coordinator> {
        state.coordinator.clone()
    }
}

impl FromRef<ApiState> for AgentTunnels {
    fn from_ref(state: &ApiState) -> AgentTunnels {
        state.agents.clone()
    }
}

/// Serves the API on `address`. It never returns.
pub(crate) async fn serve(address: SocketAddr) {
    let state = ApiState {
        database: Arc::new(Database::connect(database::connect_options_from_env()).await),
        coordinator: Arc::new(Coordinator::from_env().await),
        agents: AgentTunnels::default(),
    };
    let listener = TcpListener::bind(address)
        .await
        .expect("The API address is free");
    let router = Router::new()
        .route("/", get(hello))
        .route("/sessions", post(create_session))
        .route("/sessions/{session}/messages", post(send_message))
        .with_state(state);

    axum::serve(listener, router)
        .await
        .expect("The API server runs until the process ends");
}

async fn hello() -> &'static str {
    "Hello, world!"
}
