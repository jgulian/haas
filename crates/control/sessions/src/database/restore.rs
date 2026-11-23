use sqlx::{PgPool, query, query_as, query_scalar};

use super::barriers;
use crate::checkpoints::instance_checkpoint_root;
use file_store::FileStore;

/// Why a session can't be restored to a checkpoint.
#[derive(Debug)]
pub(crate) enum RestoreError {
    /// The checkpoint isn't one of its session's committed checkpoints.
    NoCheckpoint,
    /// The file store couldn't copy the checkpoint's files.
    FileStore,
}

/// Restores `session` to `checkpoint`: it unfreezes it, abandons its committed checkpoints after
/// the one it's restored to, and has its instances restart from that one. `checkpoint` is one of
/// `from_session`'s committed checkpoints, or of `session`'s own when `from_session` is `None` or
/// `session`.
///
/// From another session, `session`'s instances are deleted and replaced by copies of
/// `from_session`'s live instances, and it's restored to a copy of `checkpoint`: a new committed
/// checkpoint of `session`, with each instance's part copied to its copy's. It's all one
/// transaction, so no copy restores before the checkpoint's files are all copied.
pub(crate) async fn restore(
    pool: &PgPool,
    file_store: &impl FileStore,
    session: i64,
    from_session: Option<i64>,
    checkpoint: i64,
) -> Result<(), RestoreError> {
    let from_session = from_session.filter(|from_session| *from_session != session);
    let mut transaction = pool.begin().await.expect("Postgres is reachable");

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

    let restored_checkpoint = match from_session {
        None => checkpoint,
        Some(from_session) => {
            query("DELETE FROM instances WHERE session = $1")
                .bind(session)
                .execute(&mut *transaction)
                .await
                .expect("Postgres is reachable");

            let (copy, to_base): (i64, String) = query_as(
                "INSERT INTO checkpoints (session, status, resume_at)
                 SELECT $1, 'committed', resume_at FROM checkpoints WHERE id = $2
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

    barriers::raise_barrier(&mut transaction, session).await;

    query(
        "WITH unfrozen_session AS (
             UPDATE sessions SET frozen = FALSE WHERE id = $1
         ),
         later_checkpoints AS (
             UPDATE checkpoints SET status = 'abandoned'
             WHERE session = $1 AND id > $2 AND status = 'committed'
         )
         SELECT
             pg_notify('free_lease', ''),
             pg_notify(
                 'checkpoint',
                 json_build_object(
                     'RestoreRequested',
                     json_build_object('session', $1::BIGINT)
                 )::TEXT
             )",
    )
    .bind(session)
    .bind(restored_checkpoint)
    .execute(&mut *transaction)
    .await
    .expect("Postgres is reachable");

    transaction.commit().await.expect("Postgres is reachable");

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, UNIX_EPOCH};

    use sqlx::{PgPool, query, query_as, query_scalar};

    use crate::checkpoints::instance_checkpoint_root;
    use crate::reads;
    use file_store::FileStore;
    use file_store::local::LocalFileStore;
    use testing::TestDatabase;

    #[tokio::test]
    async fn restoring_a_frozen_session_unfreezes_it() {
        // Setup
        let test_database = TestDatabase::create().await;
        let pool = PgPool::connect_with(test_database.connect_options.clone())
            .await
            .unwrap();
        crate::database::create_tables(&pool).await;
        let scratch = testing::scratch();
        let file_store = LocalFileStore::open(scratch.path().join("file-store"));
        let session: i64 = query_scalar("INSERT INTO sessions (frozen) VALUES (TRUE) RETURNING id")
            .fetch_one(&pool)
            .await
            .unwrap();
        let checkpoint: i64 = query_scalar(
            "INSERT INTO checkpoints (session, status) VALUES ($1, 'committed') RETURNING id",
        )
        .bind(session)
        .fetch_one(&pool)
        .await
        .unwrap();

        // Execution
        super::restore(&pool, &file_store, session, None, checkpoint)
            .await
            .unwrap();

        // Checks
        let frozen: bool = query_scalar("SELECT frozen FROM sessions WHERE id = $1")
            .bind(session)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert!(!frozen);
    }

    #[tokio::test]
    async fn restoring_from_another_session_replaces_the_instances_and_copies_the_checkpoint() {
        // Setup
        let test_database = TestDatabase::create().await;
        let pool = PgPool::connect_with(test_database.connect_options.clone())
            .await
            .unwrap();
        crate::database::create_tables(&pool).await;
        let scratch = testing::scratch();
        let file_store = LocalFileStore::open(scratch.path().join("file-store"));
        let from_session: i64 = query_scalar("INSERT INTO sessions DEFAULT VALUES RETURNING id")
            .fetch_one(&pool)
            .await
            .unwrap();
        let from_instance: i64 = query_scalar(
            "INSERT INTO instances (session, kind, config)
             VALUES ($1, 'workspace', '{\"cpus\": 1}')
             RETURNING id",
        )
        .bind(from_session)
        .fetch_one(&pool)
        .await
        .unwrap();
        let (checkpoint, from_base): (i64, String) = query_as(
            "INSERT INTO checkpoints (session, status, resume_at)
             VALUES ($1, 'committed', to_timestamp(60))
             RETURNING id, file_store_base_location",
        )
        .bind(from_session)
        .fetch_one(&pool)
        .await
        .unwrap();
        let from_root = instance_checkpoint_root(&from_base, from_instance);
        file_store
            .put_object(&format!("{from_root}/participant"), &"saved")
            .await
            .unwrap();
        let session: i64 = query_scalar("INSERT INTO sessions (frozen) VALUES (TRUE) RETURNING id")
            .fetch_one(&pool)
            .await
            .unwrap();
        query("INSERT INTO instances (session, kind, config) VALUES ($1, 'agent', '{}')")
            .bind(session)
            .execute(&pool)
            .await
            .unwrap();

        // Execution
        super::restore(&pool, &file_store, session, Some(from_session), checkpoint)
            .await
            .unwrap();

        // Checks
        let instances: Vec<(i64, String, String)> =
            query_as("SELECT id, kind::TEXT, config::TEXT FROM instances WHERE session = $1")
                .bind(session)
                .fetch_all(&pool)
                .await
                .unwrap();
        let [(instance, kind, config)] = instances.as_slice() else {
            panic!("The session has exactly one instance: {instances:?}");
        };
        let recovery_line = reads::recovery_line(&pool, session).await.unwrap();
        let root = instance_checkpoint_root(&recovery_line.file_store_base_location, *instance);
        let copied: String = file_store
            .fetch_object(&format!("{root}/participant"))
            .await
            .unwrap();
        let frozen: bool = query_scalar("SELECT frozen FROM sessions WHERE id = $1")
            .bind(session)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(
            (
                kind.as_str(),
                config.as_str(),
                recovery_line.resume_at,
                copied.as_str(),
                frozen
            ),
            (
                "workspace",
                r#"{"cpus": 1}"#,
                UNIX_EPOCH + Duration::from_secs(60),
                "saved",
                false
            )
        );
    }
}
