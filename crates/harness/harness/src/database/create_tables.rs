use sqlx::PgPool;

/// Makes the tables `harness_schema.sql` describes, unless they're already
/// there. Callers in other processes take turns under one advisory lock, so
/// none makes a table another is making.
pub(crate) async fn create_tables(pool: &PgPool) {
    let mut transaction = pool.begin().await.expect("Postgres is reachable");

    sqlx::query("SELECT pg_advisory_xact_lock(hashtext('harness_schema.sql'))")
        .execute(&mut *transaction)
        .await
        .expect("Postgres is reachable");

    sqlx::raw_sql(include_str!("harness_schema.sql"))
        .execute(&mut *transaction)
        .await
        .expect("harness_schema.sql applies");

    transaction.commit().await.expect("Postgres is reachable");
}

#[cfg(test)]
mod tests {
    use sqlx::PgPool;

    use testing::TestDatabase;

    #[tokio::test]
    async fn creating_the_tables_again_keeps_their_rows() {
        // Setup
        let test_database = TestDatabase::create().await;
        let pool = PgPool::connect_with(test_database.connect_options.clone())
            .await
            .unwrap();
        super::create_tables(&pool).await;
        sqlx::query("INSERT INTO history_entries (agent, session, entry) VALUES (2, 1, '{}')")
            .execute(&pool)
            .await
            .unwrap();

        // Execution
        super::create_tables(&pool).await;

        // Checks
        let logged: Vec<(i64, i64)> = sqlx::query_as("SELECT agent, session FROM history_entries")
            .fetch_all(&pool)
            .await
            .unwrap();
        assert_eq!(logged, [(2, 1)]);
    }
}
