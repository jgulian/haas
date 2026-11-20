use sqlx::{PgPool, query_scalar};

pub async fn add_session(pool: &PgPool) -> i64 {
    query_scalar("INSERT INTO sessions DEFAULT VALUES RETURNING id")
        .fetch_one(pool)
        .await
        .expect("Postgres is reachable")
}
