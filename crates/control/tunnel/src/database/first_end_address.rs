use sqlx::{PgPool, query_scalar};

/// The address of the stream `name`'s first end, whose side is taken.
pub(crate) async fn first_end_address(pool: &PgPool, name: &str) -> String {
    query_scalar("SELECT address FROM stream_ends WHERE name = $1 AND side = 'first'")
        .bind(name)
        .fetch_optional(pool)
        .await
        .expect("Postgres is reachable")
        .expect("A stream's first side is taken before its second")
}
