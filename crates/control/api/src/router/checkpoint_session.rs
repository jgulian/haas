use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};

use super::session_error_status;
use coordinator::CoordinatorClient;

/// The body of a checkpoint request.
#[derive(Deserialize)]
pub(super) struct CheckpointSessionRequest {
    /// Whether the session is frozen once the checkpoint commits.
    frozen: bool,
}

/// The answer to a checkpoint request.
#[derive(Serialize)]
pub(super) struct CheckpointSessionResponse {
    /// The user's checkpoint: the one an unfrozen session is taking, or the
    /// committed one a frozen session is frozen at.
    checkpoint: u64,
}

/// Asks `session` for a checkpoint by
/// [`CoordinatorClient::checkpoint_session`]. It's a 202 with the checkpoint,
/// since an unfrozen session's commits after the call, while a frozen
/// session's is the one it's frozen at, which is already committed. Otherwise
/// it's the status [`session_error_status`] gives, a 409 for a frozen session
/// with no checkpoint.
pub(super) async fn checkpoint_session(
    State(coordinator): State<CoordinatorClient>,
    Path(session): Path<u64>,
    Json(request): Json<CheckpointSessionRequest>,
) -> Result<(StatusCode, Json<CheckpointSessionResponse>), StatusCode> {
    let checkpoint = coordinator
        .checkpoint_session(session, request.frozen)
        .await
        .map_err(session_error_status)?;

    Ok((
        StatusCode::ACCEPTED,
        Json(CheckpointSessionResponse { checkpoint }),
    ))
}
