mod checkpoint_session;
mod create_session;
mod restore_session;

use axum::Router;
use axum::routing;
use sqlx::PgPool;

use crate::database;
use checkpoint_session::checkpoint_session;
use create_session::create_session;
use restore_session::restore_session;

/// The API's routes for managing sessions.
pub async fn router(pool: PgPool) -> Router {
    database::create_tables(&pool).await;

    Router::new()
        .route("/sessions", routing::post(create_session))
        .route(
            "/sessions/{session}/checkpoint",
            routing::post(checkpoint_session),
        )
        .route(
            "/sessions/{session}/restore",
            routing::post(restore_session),
        )
        .with_state(pool)
}
