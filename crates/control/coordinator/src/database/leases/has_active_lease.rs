use sqlx::{PgPool, query_scalar};

pub(crate) async fn has_active_lease(pool: &PgPool, instance: i64, fence: i64) -> bool {
    query_scalar(
        "SELECT EXISTS (
             SELECT FROM instances
             WHERE id = $1
                 AND fence = $2
                 AND worker IS NOT NULL
                 AND lease_expires_at > now()
         )",
    )
    .bind(instance)
    .bind(fence)
    .fetch_one(pool)
    .await
    .expect("Postgres is reachable")
}
