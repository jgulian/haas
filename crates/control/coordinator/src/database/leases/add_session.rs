use sqlx::{PgPool, query_scalar};

pub(crate) async fn add_session(pool: &PgPool) -> i64 {
    query_scalar("INSERT INTO sessions (frozen) VALUES (TRUE) RETURNING id")
        .fetch_one(pool)
        .await
        .expect("Postgres is reachable")
}
