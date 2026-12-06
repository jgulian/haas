use sqlx::{PgPool, query};

use super::NOTIFY_FREE_LEASE;
use crate::database::barriers;

pub(crate) async fn unfreeze_session(pool: &PgPool, session: i64) {
    let mut transaction = pool.begin().await.expect("Postgres is reachable");

    barriers::raise_barrier(&mut transaction, session).await;

    query("UPDATE sessions SET frozen = FALSE WHERE id = $1")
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
