//! The HTTP API that users reach HaaS through.

mod create_session;
mod read_history;
mod send_message;

use std::{net::SocketAddr, sync::Arc};

use axum::{
    Router,
    extract::FromRef,
    routing::{get, post},
};
use tokio::net::TcpListener;

use create_session::create_session;
use read_history::read_history;
use send_message::send_message;

use crate::storage::database::{self, Database};

/// What every request shares: the coordinator's tables through `database`. A handler takes only
/// the ones it uses.
#[derive(Clone)]
struct ApiState {
    database: Arc<Database>,
}

impl FromRef<ApiState> for Arc<Database> {
    fn from_ref(state: &ApiState) -> Arc<Database> {
        state.database.clone()
    }
}

/// Serves the API on `address`. Once it's listening, it prints `API listening on <address>` to
/// stdout, with the port it bound when `address`'s port is 0. It never returns.
pub(crate) async fn serve(address: SocketAddr) {
    let state = ApiState {
        database: Arc::new(Database::connect(database::connect_options_from_env()).await),
    };
    let listener = TcpListener::bind(address)
        .await
        .expect("The API address is free");
    let address = listener
        .local_addr()
        .expect("A bound listener has an address");
    println!("API listening on {address}");
    let router = Router::new()
        .route("/", get(hello))
        .route("/sessions", post(create_session))
        .route("/sessions/{session}/messages", post(send_message))
        .route("/sessions/{session}/history", get(read_history))
        .with_state(state);

    axum::serve(listener, router)
        .await
        .expect("The API server runs until the process ends");
}

async fn hello() -> &'static str {
    "Hello, world!"
}
