mod read_history;
mod send_message;

use axum::Router;
use axum::routing;
use sqlx::PgPool;

use crate::database;
use read_history::read_history;
use send_message::send_message;

/// The API's routes for talking to a session's agent.
pub async fn router(pool: PgPool) -> Router {
    database::create_tables(&pool).await;

    Router::new()
        .route("/sessions/{session}/messages", routing::post(send_message))
        .route("/sessions/{session}/history", routing::get(read_history))
        .with_state(pool)
}
