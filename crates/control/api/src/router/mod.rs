mod add_instance;
mod checkpoint_session;
mod configure_allowed_hosts;
mod configure_codex_harness;
mod configure_network;
mod create_session;
mod delete_instance;
mod freeze_session;
mod restore_session;
mod unfreeze_session;

use std::sync::Arc;

use axum::http::StatusCode;
use axum::{Extension, Router, routing};
use sqlx::PgPool;

use crate::VmImages;
use add_instance::add_instance;
use checkpoint_session::checkpoint_session;
use configure_allowed_hosts::configure_allowed_hosts;
use configure_codex_harness::configure_codex_harness;
use configure_network::configure_network;
use coordinator::{CoordinatorClient, ReconfigureError, SessionError};
use create_session::create_session;
use delete_instance::delete_instance;
use file_store::{FileStore, uploads};
use freeze_session::freeze_session;
use restore_session::restore_session;
use unfreeze_session::unfreeze_session;

/// The API's routes: `coordinator`'s calls under `/coordinator`,
/// [`uploads::router`] over `file_store` under `/uploads`, and the harness's
/// routes over `pool` ([`harness::router`]) under `/harness`.
pub async fn router<F: FileStore + 'static>(
    coordinator: CoordinatorClient,
    file_store: Arc<F>,
    pool: PgPool,
    images: VmImages,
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
            routing::post(restore_session),
        )
        .route(
            "/sessions/{session}/network",
            routing::put(configure_network),
        )
        .route(
            "/sessions/{session}/instances",
            routing::post(add_instance::<F>)
                .layer((Extension(images), Extension(Arc::clone(&file_store)))),
        )
        .route(
            "/sessions/{session}/instances/{instance}",
            routing::delete(delete_instance),
        )
        .route(
            "/sessions/{session}/instances/{instance}/allowed_hosts",
            routing::put(configure_allowed_hosts),
        )
        .route(
            "/sessions/{session}/instances/{instance}/codex_harness",
            routing::put(configure_codex_harness),
        )
        .with_state(coordinator);

    Router::new()
        .nest("/coordinator", coordinator_routes)
        .nest("/uploads", uploads::router(file_store))
        .nest("/harness", harness::router(pool).await)
}

/// The status a call failing with `error` answers with: a 404 when its session
/// or instance isn't there, a 400 for an invalid network and a 409 when the
/// session's state doesn't allow the call.
fn session_error_status(error: SessionError) -> StatusCode {
    match error {
        SessionError::NotFound => StatusCode::NOT_FOUND,
        SessionError::InvalidNetwork => StatusCode::BAD_REQUEST,
        SessionError::SavedNetwork
        | SessionError::NotFrozen
        | SessionError::NotUnfrozen
        | SessionError::Faulted => StatusCode::CONFLICT,
    }
}

/// The status a reconfigure failing with `error` answers with: a 404 when an
/// instance isn't there, a 400 for invalid input, and a 409
/// when their session is Unfrozen or has a fault, or a configuration changed
/// underneath it.
fn reconfigure_error_status(error: ReconfigureError) -> StatusCode {
    match error {
        ReconfigureError::InstanceNotFound => StatusCode::NOT_FOUND,
        ReconfigureError::InstanceRepeated | ReconfigureError::InvalidConfiguration => {
            StatusCode::BAD_REQUEST
        }
        ReconfigureError::SavedConfiguration
        | ReconfigureError::SessionUnfrozen
        | ReconfigureError::SessionFaulted
        | ReconfigureError::ConfigurationChanged => StatusCode::CONFLICT,
    }
}
