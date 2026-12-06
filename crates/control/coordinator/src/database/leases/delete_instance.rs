use sqlx::{PgPool, query, query_scalar};

use super::NOTIFY_FREE_LEASE;

pub(crate) async fn delete_instance(pool: &PgPool, instance: i64) {
    let mut transaction = pool.begin().await.expect("Postgres is reachable");

    let Some(session): Option<i64> =
        query_scalar("DELETE FROM instances WHERE id = $1 RETURNING session")
            .bind(instance)
            .fetch_optional(&mut *transaction)
            .await
            .expect("Postgres is reachable")
    else {
        return;
    };

    query(
        "UPDATE checkpoints SET status = 'abandoned'
         WHERE session = $1 AND status = 'taking'",
    )
    .bind(session)
    .execute(&mut *transaction)
    .await
    .expect("Postgres is reachable");

    query(NOTIFY_FREE_LEASE)
        .execute(&mut *transaction)
        .await
        .expect("Postgres is reachable");

    transaction.commit().await.expect("Postgres is reachable");
}
