use axum::Json;
use axum::extract::{Path, State};
use serde_json::Value;
use sqlx::PgPool;

use crate::database;

/// Answers with the history of `session`'s agent ([`session_history`](database::session_history)).
pub(super) async fn read_history(
    State(pool): State<PgPool>,
    Path(session): Path<u64>,
) -> Json<Vec<Value>> {
    Json(database::session_history(&pool, session as i64).await)
}
