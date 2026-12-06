use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;

use crate::checkpoints;

#[derive(Deserialize)]
pub(super) struct CheckpointSessionRequest {
    frozen: bool,
}

#[derive(Serialize)]
pub(super) struct CheckpointSessionResponse {
    checkpoint: u64,
}

pub(super) async fn checkpoint_session(
    State(pool): State<PgPool>,
    Path(session): Path<u64>,
    Json(request): Json<CheckpointSessionRequest>,
) -> (StatusCode, Json<CheckpointSessionResponse>) {
    let checkpoint = checkpoints::request_checkpoint(&pool, session as i64, request.frozen).await;

    (
        StatusCode::ACCEPTED,
        Json(CheckpointSessionResponse {
            checkpoint: checkpoint as u64,
        }),
    )
}
