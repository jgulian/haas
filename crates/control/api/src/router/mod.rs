mod add_instance;
mod checkpoint_session;
mod configure_codex_harness;
mod create_session;
mod delete_instance;
mod freeze_session;
mod restore_session;
mod unfreeze_session;

use std::sync::Arc;

use axum::extract::FromRef;
use axum::http::StatusCode;
use axum::{Router, routing};
use sqlx::PgPool;

use add_instance::add_instance;
use checkpoint_session::checkpoint_session;
use configure_codex_harness::configure_codex_harness;
use coordinator::{CoordinatorClient, SessionError};
use create_session::create_session;
use delete_instance::delete_instance;
use file_store::FileStore;
use freeze_session::freeze_session;
use restore_session::restore_session;
use unfreeze_session::unfreeze_session;

/// What the coordinator's routes take their services from, each handler taking
/// each service as its own `State`.
struct CoordinatorRoutesState<F> {
    /// The coordinator every route calls.
    coordinator: CoordinatorClient,
    /// Where a restore copies its checkpoint's files.
    file_store: Arc<F>,
}

impl<F> Clone for CoordinatorRoutesState<F> {
    fn clone(&self) -> CoordinatorRoutesState<F> {
        CoordinatorRoutesState {
            coordinator: self.coordinator.clone(),
            file_store: self.file_store.clone(),
        }
    }
}

impl<F> FromRef<CoordinatorRoutesState<F>> for CoordinatorClient {
    fn from_ref(state: &CoordinatorRoutesState<F>) -> CoordinatorClient {
        state.coordinator.clone()
    }
}

impl<F> FromRef<CoordinatorRoutesState<F>> for Arc<F> {
    fn from_ref(state: &CoordinatorRoutesState<F>) -> Arc<F> {
        state.file_store.clone()
    }
}

/// The API's routes: `coordinator`'s calls under `/coordinator`, with restores
/// copying files in `file_store`, and the harness's routes over `pool`
/// ([`harness::router`]) under `/harness`.
pub async fn router<F: FileStore + 'static>(
    coordinator: CoordinatorClient,
    file_store: Arc<F>,
    pool: PgPool,
) -> Router {
    let coordinator_routes = Router::new()
        .route("/sessions", routing::post(create_session))
        .route("/sessions/{session}/freeze", routing::post(freeze_session))
        .route(
            "/sessions/{session}/checkpoint",
            routing::post(checkpoint_session),
        )
        .route(
            "/sessions/{session}/unfreeze",
            routing::post(unfreeze_session),
        )
        .route(
            "/sessions/{session}/restore",
            routing::post(restore_session::<F>),
        )
        .route("/sessions/{session}/instances", routing::post(add_instance))
        .route(
            "/sessions/{session}/instances/{instance}",
            routing::delete(delete_instance),
        )
        .route(
            "/sessions/{session}/instances/{instance}/codex_harness",
            routing::put(configure_codex_harness),
        )
        .with_state(CoordinatorRoutesState {
            coordinator,
            file_store,
        });

    Router::new()
        .nest("/coordinator", coordinator_routes)
        .nest("/harness", harness::router(pool).await)
}

/// The status a call failing with `error` answers with: a 404 when its session
/// or instance isn't there, and a 409 when its session's state doesn't allow
/// the call.
fn session_error_status(error: SessionError) -> StatusCode {
    match error {
        SessionError::NotFound => StatusCode::NOT_FOUND,
        SessionError::NotFrozen | SessionError::NotUnfrozen | SessionError::Faulted => {
            StatusCode::CONFLICT
        }
    }
}
