use std::sync::Arc;

use axum::{
    Json,
    extract::{Path, State},
};
use serde_json::Value;

use crate::storage::database::Database;

/// Answers with the history of `session`'s agent ([`Database::session_history`]).
pub(super) async fn read_history(
    State(database): State<Arc<Database>>,
    Path(session): Path<u64>,
) -> Json<Vec<Value>> {
    Json(database.session_history(session as i64).await)
}
