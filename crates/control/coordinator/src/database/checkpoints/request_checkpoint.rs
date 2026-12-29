use sqlx::{PgConnection, PgPool, query, query_as, query_scalar};

use crate::database::barriers;
use crate::database::leases::SessionError;
use crate::lease::Lease;

/// Gives the user a checkpoint of `session`, which is the user's from then on,
/// so the user never gets an internal one. An unfrozen session's is the
/// taking checkpoint the request joins or starts, which freezes the session
/// once it commits if `frozen` is set. A frozen session's is the committed
/// checkpoint it runs on from, and one with none has no checkpoint to give,
/// which is [`SessionError::NotUnfrozen`].
pub(crate) async fn request_checkpoint(
    pool: &PgPool,
    session: i64,
    frozen: bool,
) -> Result<i64, SessionError> {
    let mut transaction = pool.begin().await.expect("Postgres is reachable");

    let state: Option<(bool, Option<i64>)> =
        query_as("SELECT frozen, checkpoint FROM sessions WHERE id = $1 FOR UPDATE")
            .bind(session)
            .fetch_optional(&mut *transaction)
            .await
            .expect("Postgres is reachable");

    let checkpoint = match state {
        None => return Err(SessionError::NotFound),
        Some((true, None)) => return Err(SessionError::NotUnfrozen),
        Some((true, Some(checkpoint))) => {
            query("UPDATE checkpoints SET requested_by_user = TRUE WHERE id = $1")
                .bind(checkpoint)
                .execute(&mut *transaction)
                .await
                .expect("Postgres is reachable");

            checkpoint
        }
        Some((false, _)) => {
            upsert_taking_checkpoint(&mut transaction, session, frozen, None, true).await
        }
    };

    transaction.commit().await.expect("Postgres is reachable");

    Ok(checkpoint)
}

pub(crate) async fn request_checkpoint_for_lease(
    pool: &PgPool,
    lease: Lease,
    frozen: bool,
    fault: Option<&str>,
) -> Option<i64> {
    let Lease { instance, fence } = lease;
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

#[cfg(test)]
mod tests {
    use sqlx::{PgPool, query_scalar};

    use crate::database::leases;
    use crate::database::restore::{self, RestoreError};
    use testing::TestDatabase;

    #[tokio::test]
    async fn a_frozen_session_s_internal_checkpoint_restores_only_once_a_request_gives_it_to_the_user()
     {
        // Setup
        let test_database = TestDatabase::create().await;
        let pool = PgPool::connect_with(test_database.connect_options.clone())
            .await
            .unwrap();
        crate::database::create_tables(&pool).await;
        let session = leases::add_session(&pool).await;
        let internal: i64 = query_scalar(
            "WITH committed AS (
                 INSERT INTO checkpoints (session, status) VALUES ($1, 'committed') RETURNING id
             )
             UPDATE sessions SET checkpoint = (SELECT id FROM committed) WHERE id = $1
             RETURNING checkpoint",
        )
        .bind(session)
        .fetch_one(&pool)
        .await
        .unwrap();

        // Execution
        let refused = restore::restore(&pool, session, internal).await;
        let given = super::request_checkpoint(&pool, session, false).await;
        let restored = restore::restore(&pool, session, internal).await;

        // Checks
        assert_eq!(refused, Err(RestoreError::NoCheckpoint));
        assert_eq!(given, Ok(internal));
        assert_eq!(restored, Ok(()));
    }
}
