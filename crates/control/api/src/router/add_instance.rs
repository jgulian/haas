use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::{Extension, Json};
use serde::Serialize;

use super::session_error_status;
use crate::VmImages;
use coordinator::CoordinatorClient;
use instance_config::VmRequest;

/// The answer to an add-instance request.
#[derive(Serialize)]
pub(super) struct AddInstanceResponse {
    /// The new instance.
    instance: u64,
}

/// Adds an instance running the body's VM to `session` by
/// [`CoordinatorClient::add_instance`]. It's a 201 with the instance, or the
/// status [`session_error_status`] gives.
pub(super) async fn add_instance(
    State(coordinator): State<CoordinatorClient>,
    Path(session): Path<u64>,
    Extension(images): Extension<VmImages>,
    Json(vm): Json<VmRequest>,
) -> Result<(StatusCode, Json<AddInstanceResponse>), StatusCode> {
    let instance = coordinator
        .add_instance(session, images.configure(vm))
        .await
        .map_err(session_error_status)?;

    Ok((StatusCode::CREATED, Json(AddInstanceResponse { instance })))
}
