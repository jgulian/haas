use axum::{
    Json,
    extract::{Path, State},
    http::StatusCode,
};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, query_scalar};

/// What a user sends a session's agent.
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum UserMessage {
    /// Joins the running turn, or starts a turn if the agent is idle. With `interrupt`, it ends the
    /// running turn first and starts a new one.
    Steer { text: String, interrupt: bool },
    /// Ends the running turn, and does nothing if the agent is idle.
    Interrupt,
}

#[derive(Serialize)]
pub(super) struct SendMessageResponse {
    message: u64,
}

/// Stores a message for `session`'s agent and signals the session, in one statement, and returns
/// the message's ID. It's a 400 when the text has a NUL, which Postgres can't store, and a 404 when
/// the session has no agent that hasn't ended.
pub(super) async fn send_message(
    State(pool): State<PgPool>,
    Path(session): Path<u64>,
    Json(message): Json<UserMessage>,
) -> Result<Json<SendMessageResponse>, StatusCode> {
    let (text, interrupt) = match message {
        UserMessage::Steer { text, interrupt } => (Some(text), interrupt),
        UserMessage::Interrupt => (None, true),
    };
    if text.as_ref().is_some_and(|text| text.contains('\0')) {
        return Err(StatusCode::BAD_REQUEST);
    }

    let message: Option<i64> = query_scalar(
        "WITH added AS (
             INSERT INTO user_messages (session, text, interrupt)
             SELECT $1, $2, $3
             WHERE EXISTS (
                 SELECT FROM instances
                 WHERE session = $1 AND kind = 'agent' AND ended_reason IS NULL
             )
             RETURNING id
         )
         SELECT id, pg_notify('session_changed', $1::TEXT) FROM added",
    )
    .bind(session as i64)
    .bind(text)
    .bind(interrupt)
    .fetch_optional(&pool)
    .await
    .expect("Postgres is reachable");

    let Some(message) = message else {
        return Err(StatusCode::NOT_FOUND);
    };

    Ok(Json(SendMessageResponse {
        message: message as u64,
    }))
}

#[cfg(test)]
mod tests {
    use axum::{
        Json,
        extract::{Path, State},
    };
    use sqlx::{PgPool, query_as};

    use super::{UserMessage, send_message};
    use crate::{
        storage::database::{Database, leases::InstanceKind},
        testing::TestDatabase,
    };

    #[tokio::test]
    async fn sending_a_steer_stores_it_for_the_session() {
        // Setup
        let test_database = TestDatabase::create().await;
        let database = Database::connect(test_database.connect_options.clone()).await;
        let pool = PgPool::connect_with(test_database.connect_options.clone())
            .await
            .unwrap();
        let workspace = database
            .add_instance(None, InstanceKind::Workspace, 4, 2)
            .await
            .unwrap();
        database
            .add_instance(Some(workspace.session), InstanceKind::Agent, 1, 1)
            .await
            .unwrap();

        // Execution
        let Json(sent) = send_message(
            State(pool.clone()),
            Path(workspace.session as u64),
            Json(UserMessage::Steer {
                text: "hello".into(),
                interrupt: true,
            }),
        )
        .await
        .unwrap();

        // Checks
        let stored: (i64, Option<String>, bool) =
            query_as("SELECT session, text, interrupt FROM user_messages WHERE id = $1")
                .bind(sent.message as i64)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(stored, (workspace.session, Some("hello".into()), true));
    }
}
