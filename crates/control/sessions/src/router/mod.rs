mod create_session;

use axum::Router;
use axum::routing;
use sqlx::PgPool;

use crate::database;
use create_session::create_session;

/// The API's routes for managing sessions.
pub async fn router(pool: PgPool) -> Router {
    database::create_tables(&pool).await;

    Router::new()
        .route("/sessions", routing::post(create_session))
        .with_state(pool)
}
