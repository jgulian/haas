use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use serde::Deserialize;
use sqlx::PgPool;

use crate::database::restores;

#[derive(Deserialize)]
pub(super) struct RestoreSessionRequest {
    checkpoint: u64,
}

pub(super) async fn restore_session(
    State(pool): State<PgPool>,
    Path(session): Path<u64>,
    Json(request): Json<RestoreSessionRequest>,
) -> StatusCode {
    restores::restore(&pool, session as i64, request.checkpoint as i64).await;

    StatusCode::ACCEPTED
}
