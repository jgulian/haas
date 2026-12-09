use file_store::FileStore;
use sqlx::{PgPool, query, query_as, query_scalar};

use super::barriers;
use super::checkpoints::instance_checkpoint_root;

/// Why a session can't be restored to a checkpoint.
#[derive(Debug, PartialEq, Eq)]
pub enum RestoreError {
    /// The target session doesn't exist.
    SessionNotFound,
    /// The target session is not frozen.
    SessionUnfrozen,
    /// The checkpoint isn't one of its session's committed checkpoints.
    NoCheckpoint,
    /// The file store couldn't copy the checkpoint's files.
    FileStore,
}

/// Restores a frozen `session` to `checkpoint`, overriding its instances and
/// metadata with the checkpoint's configuration. If `from_session` is set and
/// unfrozen, `session` is also unfrozen and starts from the restored
/// checkpoint. The copies of `from_session`'s instances keep their IDs, so the
/// configurations and saved state they're copied with name them rightly, and
/// `session`'s next instance ID is past both theirs and its own, so none is
/// reused in it.
pub(crate) async fn restore(
    pool: &PgPool,
    file_store: &impl FileStore,
    session: i64,
    from_session: Option<i64>,
    checkpoint: i64,
) -> Result<(), RestoreError> {
    let from_session = from_session.filter(|from_session| *from_session != session);
    let mut transaction = pool.begin().await.expect("Postgres is reachable");

    let target_frozen: Option<bool> =
        query_scalar("SELECT frozen FROM sessions WHERE id = $1 FOR UPDATE")
            .bind(session)
            .fetch_optional(&mut *transaction)
            .await
            .expect("Postgres is reachable");

    match target_frozen {
        None => return Err(RestoreError::SessionNotFound),
        Some(false) => return Err(RestoreError::SessionUnfrozen),
        Some(true) => {}
    }

    let from_base: String = query_scalar(
        "SELECT file_store_base_location FROM checkpoints
         WHERE id = $1 AND session = $2 AND status = 'committed'",
    )
    .bind(checkpoint)
    .bind(from_session.unwrap_or(session))
    .fetch_optional(&mut *transaction)
    .await
    .expect("Postgres is reachable")
    .ok_or(RestoreError::NoCheckpoint)?;

    let should_unfreeze = match from_session {
        Some(from_session) => {
            let from_frozen: bool = query_scalar("SELECT frozen FROM sessions WHERE id = $1")
                .bind(from_session)
                .fetch_one(&mut *transaction)
                .await
                .expect("Postgres is reachable");

            !from_frozen
        }
        None => false,
    };

    let restored_checkpoint = match from_session {
        None => checkpoint,
        Some(from_session) => {
            query("DELETE FROM instances WHERE session = $1")
                .bind(session)
                .execute(&mut *transaction)
                .await
                .expect("Postgres is reachable");

            let (copy, to_base): (i64, String) = query_as(
                "INSERT INTO checkpoints (session, status, frozen, resume_at)
                 SELECT $1, 'committed', frozen, resume_at FROM checkpoints WHERE id = $2
                 RETURNING id, file_store_base_location",
            )
            .bind(session)
            .bind(checkpoint)
            .fetch_one(&mut *transaction)
            .await
            .expect("Postgres is reachable");

            let instances: Vec<i64> = query_scalar(
                "INSERT INTO instances (session, id, kind, config)
                 SELECT $1, id, kind, config FROM instances
                 WHERE session = $2 AND ended_reason IS NULL
                 RETURNING id",
            )
            .bind(session)
            .bind(from_session)
            .fetch_all(&mut *transaction)
            .await
            .expect("Postgres is reachable");

            query(
                "UPDATE sessions
                 SET next_instance = GREATEST(
                     next_instance,
                     (SELECT next_instance FROM sessions WHERE id = $2)
                 )
                 WHERE id = $1",
            )
            .bind(session)
            .bind(from_session)
            .execute(&mut *transaction)
            .await
            .expect("Postgres is reachable");

            for instance in instances {
                let from_root = instance_checkpoint_root(&from_base, instance);
                let to_root = instance_checkpoint_root(&to_base, instance);
                let keys = file_store
                    .list(&from_root)
                    .await
                    .map_err(|_| RestoreError::FileStore)?;
                for key in keys {
                    let name = key
                        .strip_prefix(&from_root)
                        .expect("A listed key is under its prefix");
                    file_store
                        .copy(&key, &format!("{to_root}{name}"))
                        .await
                        .map_err(|_| RestoreError::FileStore)?;
                }
            }

            copy
        }
    };

    query(
        "UPDATE checkpoints SET status = 'abandoned'
         WHERE session = $1 AND id > $2 AND status = 'committed'",
    )
    .bind(session)
    .bind(restored_checkpoint)
    .execute(&mut *transaction)
    .await
    .expect("Postgres is reachable");

    if should_unfreeze {
        barriers::raise_barrier(&mut transaction, session).await;

        query("UPDATE sessions SET frozen = FALSE, fault = NULL WHERE id = $1")
            .bind(session)
            .execute(&mut *transaction)
            .await
            .expect("Postgres is reachable");

        query("UPDATE instances SET reached_barrier = NULL WHERE session = $1")
            .bind(session)
            .execute(&mut *transaction)
            .await
            .expect("Postgres is reachable");

        query("SELECT pg_notify('free_lease', '')")
            .execute(&mut *transaction)
            .await
            .expect("Postgres is reachable");
    } else {
        query("UPDATE sessions SET fault = NULL WHERE id = $1")
            .bind(session)
            .execute(&mut *transaction)
            .await
            .expect("Postgres is reachable");
    }

    transaction.commit().await.expect("Postgres is reachable");

    Ok(())
}
