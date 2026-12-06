use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use serde::Deserialize;
use sqlx::PgPool;

use crate::database::restore;
use crate::database::restore::RestoreError;
use file_store::FileStore;

#[derive(Deserialize)]
pub(super) struct RestoreSessionRequest {
    checkpoint: u64,
    /// The session `checkpoint` is from, when it isn't the restored session.
    from_session: Option<u64>,
}

/// Restores a session to a checkpoint, by [`restore::restore`].
///
/// It's a 404 when the checkpoint isn't one of its session's committed checkpoints, and a 500 when
/// the checkpoint's files can't be copied.
pub(super) async fn restore_session<F: FileStore>(
    State(pool): State<PgPool>,
    State(file_store): State<Arc<F>>,
    Path(session): Path<u64>,
    Json(request): Json<RestoreSessionRequest>,
) -> StatusCode {
    let from_session = request.from_session.map(|from_session| from_session as i64);
    let restored = restore::restore(
        &pool,
        &*file_store,
        session as i64,
        from_session,
        request.checkpoint as i64,
    )
    .await;

    match restored {
        Ok(()) => StatusCode::ACCEPTED,
        Err(RestoreError::NoCheckpoint) => StatusCode::NOT_FOUND,
        Err(RestoreError::FileStore) => StatusCode::INTERNAL_SERVER_ERROR,
    }
}
