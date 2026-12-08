use sqlx::{PgPool, query, query_scalar};

use super::SessionError;

pub(crate) async fn freeze_session(pool: &PgPool, session: i64) -> Result<(), SessionError> {
    let mut transaction = pool.begin().await.expect("Postgres is reachable");

    let frozen: Option<bool> = query_scalar("SELECT frozen FROM sessions WHERE id = $1 FOR UPDATE")
        .bind(session)
        .fetch_optional(&mut *transaction)
        .await
        .expect("Postgres is reachable");

    match frozen {
        None => return Err(SessionError::NotFound),
        Some(true) => return Err(SessionError::NotUnfrozen),
        Some(false) => {}
    }

    query(
        "WITH frozen_session AS (
             UPDATE sessions
             SET frozen = TRUE, barrier_active = FALSE
             WHERE id = $1
         ),
         revoked_instances AS (
             UPDATE instances
             SET worker = NULL,
                 lease_expires_at = NULL,
                 fence = fence + 1,
                 reached_barrier = NULL
             WHERE session = $1
         ),
         abandoned_checkpoints AS (
             UPDATE checkpoints
             SET status = 'abandoned'
             WHERE session = $1 AND status = 'taking'
         )
         SELECT
             pg_notify('free_lease', ''),
             pg_notify(
                 'checkpoint',
                 json_build_object(
                     'Revoked',
                     json_build_object('session', $1::BIGINT)
                 )::TEXT
             )",
    )
    .bind(session)
    .execute(&mut *transaction)
    .await
    .expect("Postgres is reachable");

    transaction.commit().await.expect("Postgres is reachable");

    Ok(())
}
