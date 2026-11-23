mod checkpoint_session;
mod create_session;
mod restore_session;

use std::sync::Arc;

use axum::Router;
use axum::extract::{DefaultBodyLimit, FromRef};
use axum::routing;
use sqlx::PgPool;

use crate::database;
use checkpoint_session::checkpoint_session;
use create_session::{MAX_CREATE_SESSION_BYTES, create_session};
use file_store::FileStore;
use restore_session::restore_session;

/// What the routes' handlers take their services from, each as its own `State`.
struct RouterState<F> {
    pool: PgPool,
    file_store: Arc<F>,
}

impl<F> Clone for RouterState<F> {
    fn clone(&self) -> RouterState<F> {
        RouterState {
            pool: self.pool.clone(),
            file_store: self.file_store.clone(),
        }
    }
}

impl<F> FromRef<RouterState<F>> for PgPool {
    fn from_ref(state: &RouterState<F>) -> PgPool {
        state.pool.clone()
    }
}

impl<F> FromRef<RouterState<F>> for Arc<F> {
    fn from_ref(state: &RouterState<F>) -> Arc<F> {
        state.file_store.clone()
    }
}

/// The API's routes for managing sessions.
pub async fn router<F: FileStore + 'static>(pool: PgPool, file_store: Arc<F>) -> Router {
    database::create_tables(&pool).await;

    Router::new()
        .route(
            "/sessions",
            routing::post(create_session::<F>)
                .layer(DefaultBodyLimit::max(MAX_CREATE_SESSION_BYTES)),
        )
        .route(
            "/sessions/{session}/checkpoint",
            routing::post(checkpoint_session),
        )
        .route(
            "/sessions/{session}/restore",
            routing::post(restore_session::<F>),
        )
        .with_state(RouterState { pool, file_store })
}
