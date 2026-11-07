//! The HTTP API that users reach HaaS through.

mod create_session;
mod send_message;

use std::{net::SocketAddr, sync::Arc};

use axum::{
    Router,
    extract::FromRef,
    routing::{get, post},
};
use sqlx::PgPool;
use tokio::net::TcpListener;

use create_session::create_session;
use send_message::send_message;

use crate::storage::database::{self, Database};

/// What every request shares: the coordinator's tables through `database`, and the API's own
/// tables, from `api_schema.sql`, through `pool`. A handler takes only the one it uses.
#[derive(Clone)]
struct ApiState {
    database: Arc<Database>,
    pool: PgPool,
}

impl FromRef<ApiState> for Arc<Database> {
    fn from_ref(state: &ApiState) -> Arc<Database> {
        state.database.clone()
    }
}

impl FromRef<ApiState> for PgPool {
    fn from_ref(state: &ApiState) -> PgPool {
        state.pool.clone()
    }
}

/// Serves the API on `address`. It never returns.
pub(crate) async fn serve(address: SocketAddr) {
    let connect_options = database::connect_options_from_env();
    let state = ApiState {
        database: Arc::new(Database::connect(connect_options.clone()).await),
        pool: PgPool::connect_with(connect_options)
            .await
            .expect("Postgres is reachable"),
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
