use sqlx::types::Json;
use sqlx::{PgPool, query_scalar};

use instance_config::InstanceConfig;

pub(crate) async fn instance_config(pool: &PgPool, instance: i64) -> InstanceConfig {
    let Json(config) = query_scalar("SELECT config FROM instances WHERE id = $1")
        .bind(instance)
        .fetch_one(pool)
        .await
        .expect("Postgres is reachable");

    config
}
