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
/// checkpoint.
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

            let from_instances: Vec<i64> = query_scalar(
                "SELECT id FROM instances
                 WHERE session = $1 AND ended_reason IS NULL
                 ORDER BY id",
            )
            .bind(from_session)
            .fetch_all(&mut *transaction)
            .await
            .expect("Postgres is reachable");
            for from_instance in from_instances {
                let to_instance: i64 = query_scalar(
                    "INSERT INTO instances (session, kind, config)
                     SELECT $1, kind, config FROM instances WHERE id = $2
                     RETURNING id",
                )
                .bind(session)
                .bind(from_instance)
                .fetch_one(&mut *transaction)
                .await
                .expect("Postgres is reachable");

                let from_root = instance_checkpoint_root(&from_base, from_instance);
                let to_root = instance_checkpoint_root(&to_base, to_instance);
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
