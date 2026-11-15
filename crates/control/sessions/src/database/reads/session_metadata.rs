use sqlx::types::Json;
use sqlx::{PgPool, query_scalar};

use crate::leases::SessionMetadata;

pub async fn session_metadata(pool: &PgPool, session: i64) -> SessionMetadata {
    let Json(metadata) = query_scalar("SELECT metadata FROM sessions WHERE id = $1")
        .bind(session)
        .fetch_one(pool)
        .await
        .expect("Postgres is reachable");

    metadata
}
