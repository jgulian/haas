//! The HTTP API that users reach HaaS through.

mod create_session;

use std::{net::SocketAddr, sync::Arc};

use axum::{
    Router,
    extract::FromRef,
    routing::{get, post},
};
use tokio::net::TcpListener;

use create_session::create_session;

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

/// Serves the API on `address`. It never returns.
pub(crate) async fn serve(address: SocketAddr) {
    let state = ApiState {
        database: Arc::new(Database::connect(database::connect_options_from_env()).await),
    };
    let listener = TcpListener::bind(address)
        .await
        .expect("The API address is free");
    let router = Router::new()
        .route("/", get(hello))
        .route("/sessions", post(create_session))
        .with_state(state);

    axum::serve(listener, router)
        .await
        .expect("The API server runs until the process ends");
}

async fn hello() -> &'static str {
    "Hello, world!"
}
