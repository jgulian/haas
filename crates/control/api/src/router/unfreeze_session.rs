use axum::extract::{Path, State};
use axum::http::StatusCode;

use super::session_error_status;
use coordinator::CoordinatorClient;

/// Unfreezes `session` by [`CoordinatorClient::unfreeze_session`]. It's a 202,
/// since its instances start after the call, or the status
/// [`session_error_status`] gives.
pub(super) async fn unfreeze_session(
    State(coordinator): State<CoordinatorClient>,
    Path(session): Path<u64>,
) -> StatusCode {
    match coordinator.unfreeze_session(session).await {
        Ok(()) => StatusCode::ACCEPTED,
        Err(error) => session_error_status(error),
    }
}
