use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use serde::Deserialize;

use coordinator::{CoordinatorClient, RestoreError};

/// The body of a restore request.
#[derive(Deserialize)]
pub(super) struct RestoreSessionRequest {
    /// The committed checkpoint the session is restored to, which can be any
    /// session's.
    checkpoint: u64,
}

/// Restores `session` to a checkpoint by
/// [`CoordinatorClient::restore_session`].
///
/// It's a 202, since its instances may start after the call, a 404 when the
/// session or the checkpoint isn't there, and a 409 when the session isn't
/// frozen.
pub(super) async fn restore_session(
    State(coordinator): State<CoordinatorClient>,
    Path(session): Path<u64>,
    Json(request): Json<RestoreSessionRequest>,
) -> StatusCode {
    let restored = coordinator
        .restore_session(session, request.checkpoint)
        .await;

    match restored {
        Ok(()) => StatusCode::ACCEPTED,
        Err(RestoreError::SessionNotFound | RestoreError::NoCheckpoint) => StatusCode::NOT_FOUND,
        Err(RestoreError::SessionUnfrozen) => StatusCode::CONFLICT,
    }
}
