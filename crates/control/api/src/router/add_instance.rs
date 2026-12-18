use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::{Extension, Json};
use serde::Serialize;

use super::session_error_status;
use crate::VmImages;
use coordinator::CoordinatorClient;
use file_store::FileStore;
use instance_config::{VmConfig, VmRequest};

/// The answer to an add-instance request.
#[derive(Serialize)]
pub(super) struct AddInstanceResponse {
    /// The new instance.
    instance: u64,
}

/// Adds an instance running the body's VM to `session` by
/// [`CoordinatorClient::add_instance`]. It's a 201 with the instance, or the
/// status [`session_error_status`] gives. Before that, a VM whose upload isn't
/// in `file_store` is a 400 and adds nothing, and it's a 500 when
/// `file_store` can't tell.
pub(super) async fn add_instance<F: FileStore>(
    State(coordinator): State<CoordinatorClient>,
    Extension(file_store): Extension<Arc<F>>,
    Path(session): Path<u64>,
    Extension(images): Extension<VmImages>,
    Json(vm): Json<VmRequest>,
) -> Result<(StatusCode, Json<AddInstanceResponse>), StatusCode> {
    let vm = images.configure(vm);
    let (VmConfig::Qemu { upload, .. } | VmConfig::Firecracker { upload, .. }) = &vm;
    if let Some(upload) = upload {
        match upload.id().exists(&*file_store).await {
            Ok(true) => {}
            Ok(false) => return Err(StatusCode::BAD_REQUEST),
            Err(_) => return Err(StatusCode::INTERNAL_SERVER_ERROR),
        }
    }

    let instance = coordinator
        .add_instance(session, vm)
        .await
        .map_err(session_error_status)?;

    Ok((StatusCode::CREATED, Json(AddInstanceResponse { instance })))
}
