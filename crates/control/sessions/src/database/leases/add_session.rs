use sqlx::{PgPool, query_scalar};

/// Adds a session, already taking its first checkpoint, which each of its instances registers in
/// once it's booted.
pub async fn add_session(pool: &PgPool) -> i64 {
    query_scalar(
        "WITH session AS (
             INSERT INTO sessions DEFAULT VALUES RETURNING id
         ),
         first_checkpoint AS (
             INSERT INTO checkpoints (session)
             SELECT id FROM session
         )
         SELECT id FROM session",
    )
    .fetch_one(pool)
    .await
    .expect("Postgres is reachable")
}
