use sqlx::{PgConnection, PgPool, query, query_as, query_scalar};

pub(crate) async fn raise_barrier(connection: &mut PgConnection, session: i64) {
    query("UPDATE sessions SET barrier = barrier + 1 WHERE id = $1")
        .bind(session)
        .execute(connection)
        .await
        .expect("Postgres is reachable");
}

pub(crate) async fn reach_barrier(pool: &PgPool, instance: i64) {
    let mut transaction = pool.begin().await.expect("Postgres is reachable");

    let (session, barrier): (i64, i64) = query_as(
        "SELECT session.id, session.barrier
         FROM sessions AS session
         JOIN instances AS instance ON instance.session = session.id
         WHERE instance.id = $1
         FOR UPDATE OF session",
    )
    .bind(instance)
    .fetch_one(&mut *transaction)
    .await
    .expect("Postgres is reachable");

    query("UPDATE instances SET reached_barrier = $2 WHERE id = $1")
        .bind(instance)
        .bind(barrier)
        .execute(&mut *transaction)
        .await
        .expect("Postgres is reachable");

    let every_instance_reached: bool = query_scalar(
        "SELECT NOT EXISTS (
             SELECT FROM instances
             WHERE session = $1
                 AND ended_reason IS NULL
                 AND reached_barrier IS DISTINCT FROM $2
         )",
    )
    .bind(session)
    .bind(barrier)
    .fetch_one(&mut *transaction)
    .await
    .expect("Postgres is reachable");

    if every_instance_reached {
        query(
            "UPDATE checkpoints SET status = 'committed' WHERE session = $1 AND status = 'taking'",
        )
        .bind(session)
        .execute(&mut *transaction)
        .await
        .expect("Postgres is reachable");

        query(
            "SELECT pg_notify(
                 'checkpoint',
                 json_build_object('BarrierRelease', json_build_object('session', $1::BIGINT))::TEXT
             )",
        )
        .bind(session)
        .execute(&mut *transaction)
        .await
        .expect("Postgres is reachable");
    }

    transaction.commit().await.expect("Postgres is reachable");
}
