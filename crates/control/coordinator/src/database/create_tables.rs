use sqlx::PgPool;

/// Makes the tables `coordinator_schema.sql` describes, unless they're already
/// there. Callers in other processes take turns under one advisory lock, so
/// none makes a table another is making.
pub(crate) async fn create_tables(pool: &PgPool) {
    let mut transaction = pool.begin().await.expect("Postgres is reachable");

    sqlx::query("SELECT pg_advisory_xact_lock(hashtext('coordinator_schema.sql'))")
        .execute(&mut *transaction)
        .await
        .expect("Postgres is reachable");

    sqlx::raw_sql(include_str!("coordinator_schema.sql"))
        .execute(&mut *transaction)
        .await
        .expect("coordinator_schema.sql applies");

    transaction.commit().await.expect("Postgres is reachable");
}
