use sqlx::{PgPool, query, query_scalar};

use super::checkpoints::NOTIFY_UNUSED_CHECKPOINT;

/// Why a session can't be restored to a checkpoint.
#[derive(Debug, PartialEq, Eq)]
pub enum RestoreError {
    /// The target session doesn't exist.
    SessionNotFound,
    /// The target session is not frozen.
    SessionUnfrozen,
    /// There's no committed user checkpoint with the ID: an internal
    /// checkpoint is never the user's to restore.
    NoCheckpoint,
}

/// Restores the frozen `session` to `checkpoint`, a committed user checkpoint
/// of any session: the session's instances become the ones the checkpoint
/// holds, with their IDs, and the session runs on from it once it's unfrozen.
/// Its fault is cleared. No checkpoint changes, so every committed user
/// checkpoint can still be restored after. The instances the session already
/// has keep their fences, and its next instance ID is raised past the
/// checkpoint's instances, so none is reused in it.
pub(crate) async fn restore(
    pool: &PgPool,
    session: i64,
    checkpoint: i64,
) -> Result<(), RestoreError> {
    let mut transaction = pool.begin().await.expect("Postgres is reachable");

    let frozen: Option<bool> = query_scalar("SELECT frozen FROM sessions WHERE id = $1 FOR UPDATE")
        .bind(session)
        .fetch_optional(&mut *transaction)
        .await
        .expect("Postgres is reachable");

    match frozen {
        None => return Err(RestoreError::SessionNotFound),
        Some(false) => return Err(RestoreError::SessionUnfrozen),
        Some(true) => {}
    }

    let committed: bool = query_scalar(
        "SELECT EXISTS (
             SELECT FROM checkpoints
             WHERE id = $1 AND status = 'committed' AND requested_by_user
         )",
    )
    .bind(checkpoint)
    .fetch_one(&mut *transaction)
    .await
    .expect("Postgres is reachable");

    if !committed {
        return Err(RestoreError::NoCheckpoint);
    }

    query(
        "DELETE FROM instances
         WHERE session = $1
             AND id NOT IN (SELECT id FROM checkpoint_instances WHERE checkpoint = $2)",
    )
    .bind(session)
    .bind(checkpoint)
    .execute(&mut *transaction)
    .await
    .expect("Postgres is reachable");

    query(
        "INSERT INTO instances (session, id, kind, config)
         SELECT $1, id, kind, config FROM checkpoint_instances WHERE checkpoint = $2
         ON CONFLICT (session, id) DO UPDATE
         SET kind = EXCLUDED.kind, config = EXCLUDED.config, ended_reason = NULL",
    )
    .bind(session)
    .bind(checkpoint)
    .execute(&mut *transaction)
    .await
    .expect("Postgres is reachable");

    query(
        "UPDATE sessions
         SET checkpoint = $2,
             fault = NULL,
             next_instance = GREATEST(
                 next_instance,
                 (SELECT MAX(id) + 1 FROM checkpoint_instances WHERE checkpoint = $2)
             )
         WHERE id = $1",
    )
    .bind(session)
    .bind(checkpoint)
    .execute(&mut *transaction)
    .await
    .expect("Postgres is reachable");

    query(NOTIFY_UNUSED_CHECKPOINT)
        .execute(&mut *transaction)
        .await
        .expect("Postgres is reachable");

    transaction.commit().await.expect("Postgres is reachable");

    Ok(())
}

#[cfg(test)]
mod tests {
    use sqlx::{PgPool, query_scalar};

    use crate::database::{leases, reads};
    use testing::TestDatabase;

    /// Adds a committed user checkpoint of session `$1` holding its instances 1
    /// to `$2`, and gives its ID.
    const COMMITTED_CHECKPOINT: &str = "
        WITH checkpoint AS (
            INSERT INTO checkpoints (session, status, requested_by_user)
            VALUES ($1, 'committed', TRUE)
            RETURNING id
        ), held_instances AS (
            INSERT INTO checkpoint_instances (checkpoint, id, kind, config)
            SELECT checkpoint.id, instance, 'qemu', '{}'
            FROM checkpoint, generate_series(1, $2) AS instance
        )
        SELECT id FROM checkpoint";

    #[tokio::test]
    async fn a_session_restored_to_its_first_checkpoint_then_its_second_runs_on_from_the_second() {
        // Setup
        let test_database = TestDatabase::create().await;
        let pool = PgPool::connect_with(test_database.connect_options.clone())
            .await
            .unwrap();
        crate::database::create_tables(&pool).await;
        let session = leases::add_session(&pool).await;
        let first: i64 = query_scalar(COMMITTED_CHECKPOINT)
            .bind(session)
            .bind(1)
            .fetch_one(&pool)
            .await
            .unwrap();
        let second: i64 = query_scalar(COMMITTED_CHECKPOINT)
            .bind(session)
            .bind(2)
            .fetch_one(&pool)
            .await
            .unwrap();

        // Execution
        super::restore(&pool, session, first).await.unwrap();
        super::restore(&pool, session, second).await.unwrap();

        // Checks
        let recovery_line = reads::recovery_line(&pool, session).await.unwrap();
        let instances: Vec<i64> =
            query_scalar("SELECT id FROM instances WHERE session = $1 ORDER BY id")
                .bind(session)
                .fetch_all(&pool)
                .await
                .unwrap();
        assert_eq!(
            recovery_line.file_store_base_location,
            format!("checkpoint/{second}")
        );
        assert_eq!(instances, [1, 2]);
    }
}
