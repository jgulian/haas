use machine::SessionInstance;
use sqlx::{PgPool, query_scalar};

pub(crate) async fn has_active_lease(pool: &PgPool, instance: SessionInstance, fence: i64) -> bool {
    query_scalar(
        "SELECT EXISTS (
             SELECT FROM instances
             WHERE session = $1
                 AND id = $2
                 AND fence = $3
                 AND worker IS NOT NULL
                 AND lease_expires_at > now()
         )",
    )
    .bind(instance.session)
    .bind(instance.id as i64)
    .bind(fence)
    .fetch_one(pool)
    .await
    .expect("Postgres is reachable")
}
