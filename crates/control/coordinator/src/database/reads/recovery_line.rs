use sqlx::{FromRow, PgExecutor, query_as};

/// The checkpoint a session starts from and where its instance saves live.
#[derive(FromRow)]
pub(crate) struct RecoveryLine {
    pub(crate) id: i64,
    pub(crate) file_store_base_location: String,
}

/// The checkpoint `session` runs on from, the last one it committed or was
/// restored to, or `None` if there is none.
pub(crate) async fn recovery_line(
    executor: impl PgExecutor<'_>,
    session: i64,
) -> Option<RecoveryLine> {
    query_as(
        "SELECT checkpoint.id, checkpoint.file_store_base_location
         FROM sessions AS session
         JOIN checkpoints AS checkpoint ON checkpoint.id = session.checkpoint
         WHERE session.id = $1",
    )
    .bind(session)
    .fetch_optional(executor)
    .await
    .expect("Postgres is reachable")
}

#[cfg(test)]
mod tests {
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
        let session: i64 = query_scalar("INSERT INTO sessions DEFAULT VALUES RETURNING id")
            .fetch_one(&pool)
            .await
            .unwrap();
        let checkpoint: i64 = query_scalar(
            "WITH checkpoint AS (
                 INSERT INTO checkpoints (session, status)
                 VALUES ($1, 'committed')
                 RETURNING id
             ),
             runs_on_from AS (
                 UPDATE sessions SET checkpoint = (SELECT id FROM checkpoint) WHERE id = $1
             )
             SELECT id FROM checkpoint",
        )
        .bind(session)
        .fetch_one(&pool)
        .await
        .unwrap();

        // Execution
        let recovery_line = super::recovery_line(&pool, session).await.unwrap();

        // Checks
        assert_eq!(recovery_line.id, checkpoint);
        assert_eq!(
            recovery_line.file_store_base_location,
            format!("checkpoint/{checkpoint}")
        );
    }
}
