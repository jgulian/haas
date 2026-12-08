use sqlx::{PgPool, query, query_scalar};

use super::SessionError;

pub(crate) async fn delete_instance(pool: &PgPool, instance: i64) -> Result<(), SessionError> {
    let mut transaction = pool.begin().await.expect("Postgres is reachable");

    let frozen: Option<bool> = query_scalar(
        "SELECT session.frozen
         FROM sessions AS session
         JOIN instances AS instance ON instance.session = session.id
         WHERE instance.id = $1
         FOR UPDATE OF session",
    )
    .bind(instance)
    .fetch_optional(&mut *transaction)
    .await
    .expect("Postgres is reachable");

    match frozen {
        None => return Err(SessionError::NotFound),
        Some(false) => return Err(SessionError::NotFrozen),
        Some(true) => {}
    }

    query("DELETE FROM instances WHERE id = $1")
        .bind(instance)
        .execute(&mut *transaction)
        .await
        .expect("Postgres is reachable");

    transaction.commit().await.expect("Postgres is reachable");

    Ok(())
}
