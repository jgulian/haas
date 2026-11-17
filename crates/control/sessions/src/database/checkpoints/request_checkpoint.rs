use sqlx::{PgPool, query_scalar};

pub async fn request_checkpoint(pool: &PgPool, session: i64, frozen: bool) -> i64 {
    query_scalar(
        "WITH frozen_session AS (
             UPDATE sessions SET frozen = TRUE WHERE id = $1 AND $2
         ),
         requested_checkpoint AS (
             INSERT INTO checkpoints (session)
             VALUES ($1)
             ON CONFLICT (session) WHERE status = 'taking' DO NOTHING
             RETURNING id, file_store_base_location
         ),
         notified_checkpoint AS (
             SELECT
                 id,
                 pg_notify(
                     'checkpoint',
                     json_build_object(
                         'Requested',
                         json_build_object(
                             'session', $1::BIGINT,
                             'checkpoint', id,
                             'frozen', $2::BOOLEAN,
                             'file_store_base_location', file_store_base_location
                         )
                     )::TEXT
                 )
             FROM requested_checkpoint
         )
         SELECT id FROM notified_checkpoint
         UNION ALL
         SELECT id FROM checkpoints WHERE session = $1 AND status = 'taking'",
    )
    .bind(session)
    .bind(frozen)
    .fetch_one(pool)
    .await
    .expect("Postgres is reachable")
}

#[cfg(test)]
mod tests {
    use sqlx::{PgPool, query_as, query_scalar};

    use testing::TestDatabase;

    #[tokio::test]
    async fn requesting_a_frozen_checkpoint_inserts_it_and_freezes_the_session() {
        // Setup
        let test_database = TestDatabase::create().await;
        let pool = PgPool::connect_with(test_database.connect_options.clone())
            .await
            .unwrap();
        crate::database::create_tables(&pool).await;
        let session: i64 = query_scalar(
            r#"INSERT INTO sessions (metadata) VALUES ('{"harness_model": "open-test-model", "context_window": 272000, "tools": [], "model_request_handler": {"remote": {"url": "http://localhost/v1/responses", "credentials": "test"}}}') RETURNING id"#,
        )
        .fetch_one(&pool)
        .await
        .unwrap();

        // Execution
        super::request_checkpoint(&pool, session, true).await;

        // Checks
        let stored: (String, bool) = query_as(
            "SELECT checkpoints.status::TEXT, sessions.frozen
             FROM checkpoints
             JOIN sessions ON sessions.id = checkpoints.session",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(stored, ("taking".into(), true));
    }
}
