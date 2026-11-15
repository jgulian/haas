use sqlx::PgPool;
use sqlx::types::Json;

use super::SEND_MESSAGE_REQUEST_CHANNEL;
use harness_standard::UserMessage;

/// Records `message` for `session`'s agent, wakes the session's listeners, and answers with the
/// request's ID, or nothing if there's no such session. A session's requests commit in the order of
/// their IDs, since each takes the session's lock before it takes its ID.
pub(crate) async fn add_send_message_request(
    pool: &PgPool,
    session: i64,
    message: &UserMessage,
) -> Option<i64> {
    let mut transaction = pool.begin().await.expect("Postgres is reachable");

    sqlx::query("SELECT FROM sessions WHERE id = $1 FOR UPDATE")
        .bind(session)
        .fetch_optional(&mut *transaction)
        .await
        .expect("Postgres is reachable")?;

    let request = sqlx::query_scalar(
        "INSERT INTO send_message_requests (session, request_data)
         VALUES ($1, $2)
         RETURNING id",
    )
    .bind(session)
    .bind(Json(message))
    .fetch_one(&mut *transaction)
    .await
    .expect("Postgres is reachable");

    sqlx::query("SELECT pg_notify($1, $2)")
        .bind(SEND_MESSAGE_REQUEST_CHANNEL)
        .bind(session.to_string())
        .execute(&mut *transaction)
        .await
        .expect("Postgres is reachable");

    transaction.commit().await.expect("Postgres is reachable");

    Some(request)
}

#[cfg(test)]
mod tests {
    use sqlx::PgPool;
    use sqlx::types::Json;

    use harness_standard::UserMessage;
    use testing::TestDatabase;

    #[tokio::test]
    async fn adding_a_request_records_its_message_for_the_session() {
        // Setup
        let test_database = TestDatabase::create().await;
        let pool = PgPool::connect_with(test_database.connect_options.clone())
            .await
            .unwrap();
        sessions::create_tables(&pool).await;
        crate::database::create_tables(&pool).await;
        let session: i64 = sqlx::query_scalar(
            r#"INSERT INTO sessions (metadata) VALUES ('{"harness_model": "open-test-model", "context_window": 272000, "tools": [], "model_request_handler": {"remote": {"url": "http://localhost/v1/responses", "credentials": "test"}}}') RETURNING id"#,
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        let steer = UserMessage::Steer {
            text: "hello".into(),
            interrupt: false,
        };

        // Execution
        let request = super::add_send_message_request(&pool, session, &steer)
            .await
            .unwrap();

        // Checks
        let recorded: Vec<(i64, i64, Json<UserMessage>)> =
            sqlx::query_as("SELECT id, session, request_data FROM send_message_requests")
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(recorded, [(request, session, Json(steer))]);
    }
}
