use sqlx::{Type, query, query_scalar};

use super::Database;
use crate::coordinator::transport::StreamFull;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Type)]
#[sqlx(type_name = "stream_side", rename_all = "lowercase")]
pub(crate) enum StreamSide {
    First,
    Second,
}

impl Database {
    pub(crate) async fn open_stream(
        &self,
        instance: i64,
        name: &str,
    ) -> Result<StreamSide, StreamFull> {
        let mut transaction = self.pool.begin().await.expect("Postgres is reachable");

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
}
