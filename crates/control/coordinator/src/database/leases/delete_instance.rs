use machine::SessionInstance;
use sqlx::{PgPool, query, query_scalar};

use super::SessionError;

pub(crate) async fn delete_instance(
    pool: &PgPool,
    instance: SessionInstance,
) -> Result<(), SessionError> {
    let mut transaction = pool.begin().await.expect("Postgres is reachable");

    let frozen: Option<bool> = query_scalar(
        "SELECT session.frozen
         FROM sessions AS session
         JOIN instances AS instance ON instance.session = session.id
         WHERE session.id = $1 AND instance.id = $2
         FOR UPDATE OF session",
    )
    .bind(instance.session)
    .bind(instance.id as i64)
    .fetch_optional(&mut *transaction)
    .await
    .expect("Postgres is reachable");

    match frozen {
        None => return Err(SessionError::NotFound),
        Some(false) => return Err(SessionError::NotFrozen),
        Some(true) => {}
    }

    query("DELETE FROM instances WHERE session = $1 AND id = $2")
        .bind(instance.session)
        .bind(instance.id as i64)
        .execute(&mut *transaction)
        .await
        .expect("Postgres is reachable");

    transaction.commit().await.expect("Postgres is reachable");

    Ok(())
}
