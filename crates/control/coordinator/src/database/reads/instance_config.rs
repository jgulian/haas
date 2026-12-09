use sqlx::types::Json;
use sqlx::{PgPool, query_scalar};

use instance_config::InstanceConfig;
use machine::SessionInstance;

pub(crate) async fn instance_config(pool: &PgPool, instance: SessionInstance) -> InstanceConfig {
    let Json(config) = query_scalar("SELECT config FROM instances WHERE session = $1 AND id = $2")
        .bind(instance.session)
        .bind(instance.id as i64)
        .fetch_one(pool)
        .await
        .expect("Postgres is reachable");

    config
}
