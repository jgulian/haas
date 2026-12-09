use axum::extract::{Path, State};
use axum::http::StatusCode;

use super::session_error_status;
use coordinator::CoordinatorClient;

/// Deletes `session`'s `instance` by [`CoordinatorClient::delete_instance`].
/// It's a 204, or the status [`session_error_status`] gives.
pub(super) async fn delete_instance(
    State(coordinator): State<CoordinatorClient>,
    Path((session, instance)): Path<(u64, u64)>,
) -> StatusCode {
    match coordinator.delete_instance(session, instance).await {
        Ok(()) => StatusCode::NO_CONTENT,
        Err(error) => session_error_status(error),
    }
}
