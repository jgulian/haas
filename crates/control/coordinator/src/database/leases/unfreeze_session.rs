use sqlx::{PgPool, query, query_as};

use super::{NOTIFY_FREE_LEASE, SessionError};
use crate::database::barriers;

pub(crate) async fn unfreeze_session(pool: &PgPool, session: i64) -> Result<(), SessionError> {
    let mut transaction = pool.begin().await.expect("Postgres is reachable");

    let state: Option<(bool, Option<String>)> =
        query_as("SELECT frozen, fault FROM sessions WHERE id = $1 FOR UPDATE")
            .bind(session)
            .fetch_optional(&mut *transaction)
            .await
            .expect("Postgres is reachable");

    match state {
        None => return Err(SessionError::NotFound),
        Some((false, _)) => return Err(SessionError::NotFrozen),
        Some((true, Some(_))) => return Err(SessionError::Faulted),
        Some((true, None)) => {}
    }

    barriers::raise_barrier(&mut transaction, session).await;

    query("UPDATE sessions SET frozen = FALSE WHERE id = $1")
        .bind(session)
        .execute(&mut *transaction)
        .await
        .expect("Postgres is reachable");

    query("UPDATE instances SET reached_barrier = NULL WHERE session = $1")
        .bind(session)
        .execute(&mut *transaction)
        .await
        .expect("Postgres is reachable");

    query(NOTIFY_FREE_LEASE)
        .execute(&mut *transaction)
        .await
        .expect("Postgres is reachable");

    transaction.commit().await.expect("Postgres is reachable");

    Ok(())
}
