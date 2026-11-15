use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use sqlx::PgPool;

use crate::database;
use harness_standard::UserMessage;

/// Records a message for `session`'s agent, which reads it from the database.
pub(super) async fn send_message(
    State(pool): State<PgPool>,
    Path(session): Path<u64>,
    Json(message): Json<UserMessage>,
) -> StatusCode {
    let request = database::add_send_message_request(&pool, session as i64, &message).await;
    if request.is_none() {
        unimplemented!("a message for a session that doesn't exist");
    }

    StatusCode::ACCEPTED
}
