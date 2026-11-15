use sqlx::{PgPool, query_scalar};

pub async fn first_end_address(pool: &PgPool, session: i64, name: &str) -> Option<String> {
    query_scalar(
        "SELECT worker.address
         FROM stream_ends AS stream_end
         JOIN instances AS instance ON instance.id = stream_end.instance
         JOIN workers AS worker ON worker.id = instance.worker
         WHERE stream_end.session = $1 AND stream_end.name = $2 AND stream_end.side = 'first'",
    )
    .bind(session)
    .bind(name)
    .fetch_optional(pool)
    .await
    .expect("Postgres is reachable")
}
