use sqlx::{PgPool, query_scalar};

/// Adds a session. A `frozen` one has none of its instances taken until it's restored.
pub(crate) async fn add_session(pool: &PgPool, frozen: bool) -> i64 {
    query_scalar("INSERT INTO sessions (frozen) VALUES ($1) RETURNING id")
        .bind(frozen)
        .fetch_one(pool)
        .await
        .expect("Postgres is reachable")
}
