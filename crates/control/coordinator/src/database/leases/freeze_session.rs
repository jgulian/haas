use sqlx::{PgConnection, PgPool, query, query_scalar};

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

    revoke_session(&mut transaction, session, None).await;

    transaction.commit().await.expect("Postgres is reachable");

    Ok(())
}

/// Freezes `session` at the checkpoint it runs on from, faulted with `fault`
/// unless it already has a fault: abandons its taking checkpoint, ends its
/// barrier, and revokes every lease of it, telling workers with `free_lease`
/// and [`crate::database::checkpoints::CheckpointEvent::Revoked`].
pub(crate) async fn revoke_session(
    connection: &mut PgConnection,
    session: i64,
    fault: Option<&str>,
) {
    query(
        "WITH frozen_session AS (
             UPDATE sessions
             SET frozen = TRUE, barrier_active = FALSE, fault = COALESCE(fault, $2)
             WHERE id = $1
             RETURNING barrier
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
                     json_build_object('session', $1::BIGINT, 'barrier', barrier)
                 )::TEXT
             )
         FROM frozen_session",
    )
    .bind(session)
    .bind(fault)
    .execute(connection)
    .await
    .expect("Postgres is reachable");
}
