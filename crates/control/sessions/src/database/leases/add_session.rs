use sqlx::types::Json;
use sqlx::{PgPool, query_scalar};

use super::SessionMetadata;

/// Adds a session, already taking its first checkpoint, which each of its instances registers in
/// once it's booted.
pub async fn add_session(pool: &PgPool, metadata: &SessionMetadata) -> i64 {
    query_scalar(
        "WITH session AS (
             INSERT INTO sessions (metadata) VALUES ($1) RETURNING id
         ),
         first_checkpoint AS (
             INSERT INTO checkpoints (session)
             SELECT id FROM session
         )
         SELECT id FROM session",
    )
    .bind(Json(metadata))
    .fetch_one(pool)
    .await
    .expect("Postgres is reachable")
}
