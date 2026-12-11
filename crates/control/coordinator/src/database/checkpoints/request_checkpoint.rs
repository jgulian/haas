use machine::SessionInstance;
use sqlx::{PgConnection, PgPool, query, query_as, query_scalar};

use crate::database::barriers;
use crate::database::leases::SessionError;

pub(crate) async fn request_checkpoint(
    pool: &PgPool,
    session: i64,
    frozen: bool,
) -> Result<i64, SessionError> {
    let mut transaction = pool.begin().await.expect("Postgres is reachable");

    let session_frozen: Option<bool> =
        query_scalar("SELECT frozen FROM sessions WHERE id = $1 FOR UPDATE")
            .bind(session)
            .fetch_optional(&mut *transaction)
            .await
            .expect("Postgres is reachable");

    match session_frozen {
        None => return Err(SessionError::NotFound),
        Some(true) => return Err(SessionError::NotUnfrozen),
        Some(false) => {}
    }

    let checkpoint = upsert_taking_checkpoint(&mut transaction, session, frozen, None, true).await;

    transaction.commit().await.expect("Postgres is reachable");

    Ok(checkpoint)
}

pub(crate) async fn request_checkpoint_for_lease(
    pool: &PgPool,
    instance: SessionInstance,
    fence: i64,
    frozen: bool,
    fault: Option<&str>,
) -> Option<i64> {
    let mut transaction = pool.begin().await.expect("Postgres is reachable");

    let row: Option<(bool, i64, bool)> = query_as(
        "SELECT
             session.frozen,
             instance.fence,
             instance.worker IS NOT NULL AND instance.lease_expires_at > now()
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

    let (session_frozen, current_fence, lease_active) = row?;
    if session_frozen || current_fence != fence || !lease_active {
        return None;
    }

    let checkpoint =
        upsert_taking_checkpoint(&mut transaction, instance.session, frozen, fault, false).await;

    transaction.commit().await.expect("Postgres is reachable");

    Some(checkpoint)
}

/// Joins a request to `session`'s taking checkpoint, or starts one with a new
/// barrier, and returns its ID. The checkpoint is the user's if any request
/// it joins is: `requested_by_user` says whether this one is.
async fn upsert_taking_checkpoint(
    connection: &mut PgConnection,
    session: i64,
    frozen: bool,
    fault: Option<&str>,
    requested_by_user: bool,
) -> i64 {
    let existing: Option<i64> = query_scalar(
        "UPDATE checkpoints
         SET frozen = $2 OR fault IS NOT NULL OR $3 IS NOT NULL,
             fault = COALESCE(fault, $3),
             requested_by_user = requested_by_user OR $4
         WHERE session = $1 AND status = 'taking'
         RETURNING id",
    )
    .bind(session)
    .bind(frozen)
    .bind(fault)
    .bind(requested_by_user)
    .fetch_optional(&mut *connection)
    .await
    .expect("Postgres is reachable");

    if let Some(checkpoint) = existing {
        return checkpoint;
    }

    let (checkpoint, file_store_base_location): (i64, String) = query_as(
        "INSERT INTO checkpoints (session, frozen, fault, requested_by_user)
         VALUES ($1, $2 OR $3 IS NOT NULL, $3, $4)
         RETURNING id, file_store_base_location",
    )
    .bind(session)
    .bind(frozen)
    .bind(fault)
    .bind(requested_by_user)
    .fetch_one(&mut *connection)
    .await
    .expect("Postgres is reachable");

    let barrier = barriers::raise_barrier(connection, session).await;

    query("UPDATE instances SET reached_barrier = NULL WHERE session = $1")
        .bind(session)
        .execute(&mut *connection)
        .await
        .expect("Postgres is reachable");

    query(
        "SELECT pg_notify(
             'checkpoint',
             json_build_object(
                 'Requested',
                 json_build_object(
                     'session', $1::BIGINT,
                     'checkpoint', $2::BIGINT,
                     'barrier', $4::BIGINT,
                     'file_store_base_location', $3::TEXT
                 )
             )::TEXT
         )",
    )
    .bind(session)
    .bind(checkpoint)
    .bind(file_store_base_location)
    .bind(barrier)
    .execute(&mut *connection)
    .await
    .expect("Postgres is reachable");

    checkpoint
}
