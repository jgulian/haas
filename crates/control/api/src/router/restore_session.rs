use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use serde::Deserialize;

use coordinator::{CoordinatorClient, RestoreError};
use file_store::FileStore;

/// The body of a restore request.
#[derive(Deserialize)]
pub(super) struct RestoreSessionRequest {
    /// The committed checkpoint the session is restored to.
    checkpoint: u64,
    /// The session `checkpoint` is from, when it isn't the restored session.
    from_session: Option<u64>,
}

/// Restores `session` to a checkpoint by
/// [`CoordinatorClient::restore_session`], copying the checkpoint's files in
/// `file_store`.
///
/// It's a 202, since its instances may start after the call, a 404 when the
/// session or the checkpoint isn't there, a 409 when the session isn't frozen,
/// and a 500 when `file_store` can't copy the checkpoint's files.
pub(super) async fn restore_session<F: FileStore>(
    State(coordinator): State<CoordinatorClient>,
    State(file_store): State<Arc<F>>,
    Path(session): Path<u64>,
    Json(request): Json<RestoreSessionRequest>,
) -> StatusCode {
    let restored = coordinator
        .restore_session(
            &*file_store,
            session,
            request.from_session,
            request.checkpoint,
        )
        .await;

    match restored {
        Ok(()) => StatusCode::ACCEPTED,
        Err(RestoreError::SessionNotFound | RestoreError::NoCheckpoint) => StatusCode::NOT_FOUND,
        Err(RestoreError::SessionUnfrozen) => StatusCode::CONFLICT,
        Err(RestoreError::FileStore) => StatusCode::INTERNAL_SERVER_ERROR,
    }
}
