use sqlx::{PgPool, query, query_scalar};

use super::{StreamFull, StreamSide};

pub async fn open_stream(
    pool: &PgPool,
    instance: i64,
    name: &str,
) -> Result<StreamSide, StreamFull> {
    let mut transaction = pool.begin().await.expect("Postgres is reachable");

    query(
        "SELECT FROM sessions
         WHERE id = (SELECT session FROM instances WHERE id = $1)
         FOR UPDATE",
    )
    .bind(instance)
    .execute(&mut *transaction)
    .await
    .expect("Postgres is reachable");

    let side: Option<StreamSide> = query_scalar(
        "WITH opening_instance AS (
             SELECT id, session FROM instances WHERE id = $1
         ),
         own_side AS (
             SELECT side FROM stream_ends WHERE instance = $1 AND name = $2
         ),
         taken_side AS (
             INSERT INTO stream_ends (session, name, side, instance)
             SELECT opening_instance.session, $2, sides.side, opening_instance.id
             FROM opening_instance, (VALUES ('first'::stream_side), ('second'::stream_side)) AS sides (side)
             WHERE NOT EXISTS (SELECT FROM own_side)
                 AND NOT EXISTS (
                     SELECT FROM stream_ends
                     WHERE session = opening_instance.session
                         AND name = $2
                         AND side = sides.side
                 )
             ORDER BY sides.side
             LIMIT 1
             RETURNING side
         )
         SELECT side FROM own_side
         UNION ALL
         SELECT side FROM taken_side",
    )
    .bind(instance)
    .bind(name)
    .fetch_optional(&mut *transaction)
    .await
    .expect("Postgres is reachable");

    transaction.commit().await.expect("Postgres is reachable");

    side.ok_or(StreamFull)
}

#[cfg(test)]
mod tests {
    use std::num::{NonZeroU16, NonZeroU32};

    use sqlx::{PgPool, query_as};

    use crate::leases;
    use crate::leases::{InstanceConfig, ModelRequestHandler, SessionMetadata};
    use crate::streams::StreamSide;
    use testing::TestDatabase;

    #[tokio::test]
    async fn opening_a_stream_takes_its_first_side() {
        // Setup
        let test_database = TestDatabase::create().await;
        let pool = PgPool::connect_with(test_database.connect_options.clone())
            .await
            .unwrap();
        crate::database::create_tables(&pool).await;
        let session = leases::add_session(
            &pool,
            &SessionMetadata {
                harness_model: "open-test-model".into(),
                reasoning_effort: None,
                context_window: 272000,
                tools: Vec::new(),
                model_request_handler: ModelRequestHandler::Remote {
                    url: "http://localhost/v1/responses".into(),
                    credentials: "test".into(),
                },
            },
        )
        .await;
        let instance = leases::add_instance(
            &pool,
            session,
            &InstanceConfig::Workspace {
                memory_gbs: NonZeroU16::new(4).unwrap(),
                cpus: NonZeroU16::new(4).unwrap(),
                disk_gbs: NonZeroU32::MIN,
            },
        )
        .await
        .unwrap();

        // Execution
        let side = super::open_stream(&pool, instance, "terminal").await;

        // Checks
        let stored: (i64, String, StreamSide, i64) =
            query_as("SELECT session, name, side, instance FROM stream_ends")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(side, Ok(StreamSide::First));
        assert_eq!(
            stored,
            (session, "terminal".into(), StreamSide::First, instance)
        );
    }
}
