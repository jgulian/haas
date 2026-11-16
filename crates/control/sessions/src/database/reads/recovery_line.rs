use std::time::{Duration, UNIX_EPOCH};

use sqlx::{PgPool, query_as};

use super::RecoveryLine;

pub async fn recovery_line(pool: &PgPool, session: i64) -> Option<RecoveryLine> {
    let (checkpoint, file_store_base_location, resume_at_micros): (i64, String, i64) = query_as(
        "SELECT
             id,
             file_store_base_location,
             (EXTRACT(EPOCH FROM resume_at) * 1000000)::BIGINT
         FROM checkpoints
         WHERE session = $1 AND status = 'committed'
         ORDER BY id DESC
         LIMIT 1",
    )
    .bind(session)
    .fetch_optional(pool)
    .await
    .expect("Postgres is reachable")?;

    Some(RecoveryLine {
        checkpoint,
        file_store_base_location,
        resume_at: UNIX_EPOCH + Duration::from_micros(resume_at_micros as u64),
    })
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, UNIX_EPOCH};

    use sqlx::{PgPool, query_scalar};

    use testing::TestDatabase;

    #[tokio::test]
    async fn the_recovery_line_is_the_sessions_committed_checkpoint() {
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
        let checkpoint: i64 = query_scalar(
            "INSERT INTO checkpoints (session, status, resume_at)
             VALUES ($1, 'committed', to_timestamp(60))
             RETURNING id",
        )
        .bind(session)
        .fetch_one(&pool)
        .await
        .unwrap();

        // Execution
        let recovery_line = super::recovery_line(&pool, session).await.unwrap();

        // Checks
        assert_eq!(
            (recovery_line.checkpoint, recovery_line.resume_at),
            (checkpoint, UNIX_EPOCH + Duration::from_secs(60))
        );
    }
}
