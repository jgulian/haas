use sqlx::{PgPool, query_scalar};

/// The instances of `session` other than `instance` that haven't ended.
pub(crate) async fn other_instances(pool: &PgPool, session: i64, instance: i64) -> Vec<i64> {
    query_scalar(
        "SELECT id FROM instances
         WHERE session = $1 AND id <> $2 AND ended_reason IS NULL
         ORDER BY id",
    )
    .bind(session)
    .bind(instance)
    .fetch_all(pool)
    .await
    .expect("Postgres is reachable")
}
