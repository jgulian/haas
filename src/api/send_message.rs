use std::sync::Arc;

use axum::{
    Json,
    extract::{Path, State},
    http::StatusCode,
};

use crate::storage::database::{Database, send_message_requests::UserMessage};

/// Records a message for `session`'s agent, which reads it from the database.
pub(super) async fn send_message(
    State(database): State<Arc<Database>>,
    Path(session): Path<u64>,
    Json(message): Json<UserMessage>,
) -> StatusCode {
    let request = database
        .add_send_message_request(session as i64, &message)
        .await;
    if request.is_none() {
        unimplemented!("a message for a session that doesn't exist");
    }

    StatusCode::ACCEPTED
}
