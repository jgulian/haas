use sqlx::{PgPool, Type, query, query_scalar};

#[derive(Debug, PartialEq)]
pub struct StreamFull;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Type)]
#[sqlx(type_name = "stream_side", rename_all = "lowercase")]
pub(crate) enum StreamSide {
    First,
    Second,
}

/// Takes a side of the stream `name` for `owner`, whose end is at `address`:
/// the side `owner` already has, now at `address`, or else the first free one.
/// Owners opening the same stream take turns, so no two take one side.
pub(crate) async fn open_stream(
    pool: &PgPool,
    name: &str,
    owner: i64,
    address: &str,
) -> Result<StreamSide, StreamFull> {
    let mut transaction = pool.begin().await.expect("Postgres is reachable");

    query("SELECT pg_advisory_xact_lock(hashtext($1))")
        .bind(name)
        .execute(&mut *transaction)
        .await
        .expect("Postgres is reachable");

    let side: Option<StreamSide> = query_scalar(
        "WITH own_side AS (
             UPDATE stream_ends SET address = $3 WHERE name = $1 AND owner = $2 RETURNING side
         ),
         taken_side AS (
             INSERT INTO stream_ends (name, side, owner, address)
             SELECT $1, sides.side, $2, $3
             FROM (VALUES ('first'::stream_side), ('second'::stream_side)) AS sides (side)
             WHERE NOT EXISTS (SELECT FROM own_side)
                 AND NOT EXISTS (
                     SELECT FROM stream_ends WHERE name = $1 AND side = sides.side
                 )
             ORDER BY sides.side
             LIMIT 1
             RETURNING side
         )
         SELECT side FROM own_side
         UNION ALL
         SELECT side FROM taken_side",
    )
    .bind(name)
    .bind(owner)
    .bind(address)
    .fetch_optional(&mut *transaction)
    .await
    .expect("Postgres is reachable");

    transaction.commit().await.expect("Postgres is reachable");

    side.ok_or(StreamFull)
}

#[cfg(test)]
mod tests {
    use sqlx::{PgPool, query_as};

    use super::StreamSide;
    use testing::TestDatabase;

    #[tokio::test]
    async fn opening_a_stream_takes_its_first_side() {
        // Setup
        let test_database = TestDatabase::create().await;
        let pool = PgPool::connect_with(test_database.connect_options.clone())
            .await
            .unwrap();
        crate::database::create_tables(&pool).await;

        // Execution
        let side = super::open_stream(&pool, "terminal", 1, "127.0.0.1:1").await;

        // Checks
        let stored: (String, StreamSide, i64, String) =
            query_as("SELECT name, side, owner, address FROM stream_ends")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(side, Ok(StreamSide::First));
        assert_eq!(
            stored,
            (
                "terminal".into(),
                StreamSide::First,
                1,
                "127.0.0.1:1".into()
            )
        );
    }
}
