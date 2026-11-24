use axum::extract::{Path, State};
use axum::http::StatusCode;

use super::session_error_status;
use coordinator::CoordinatorClient;

/// Freezes `session` by [`CoordinatorClient::freeze_session`]. It's a 202,
/// since its instances stop after the call, or the status
/// [`session_error_status`] gives.
pub(super) async fn freeze_session(
    State(coordinator): State<CoordinatorClient>,
    Path(session): Path<u64>,
) -> StatusCode {
    match coordinator.freeze_session(session).await {
        Ok(()) => StatusCode::ACCEPTED,
        Err(error) => session_error_status(error),
    }
}
