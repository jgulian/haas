use sqlx::{PgPool, query};

pub(crate) async fn restore(pool: &PgPool, session: i64) {
    query(
        "WITH unfrozen_session AS (
             UPDATE sessions SET frozen = FALSE WHERE id = $1
         )
         SELECT pg_notify('free_lease', '')",
    )
    .bind(session)
    .execute(pool)
    .await
    .expect("Postgres is reachable");
}

#[cfg(test)]
mod tests {
    use sqlx::{PgPool, query_scalar};

    use testing::TestDatabase;

    #[tokio::test]
    async fn restoring_a_frozen_session_unfreezes_it() {
        // Setup
        let test_database = TestDatabase::create().await;
        let pool = PgPool::connect_with(test_database.connect_options.clone())
            .await
            .unwrap();
        crate::database::create_tables(&pool).await;
        let session: i64 = query_scalar(r#"INSERT INTO sessions (frozen, metadata) VALUES (TRUE, '{"harness_model": "open-test-model", "context_window": 272000, "tools": [], "model_request_handler": {"remote": {"url": "http://localhost/v1/responses", "credentials": "test"}}}') RETURNING id"#)
            .fetch_one(&pool)
            .await
            .unwrap();

        // Execution
        super::restore(&pool, session).await;

        // Checks
        let frozen: bool = query_scalar("SELECT frozen FROM sessions WHERE id = $1")
            .bind(session)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert!(!frozen);
    }
}
