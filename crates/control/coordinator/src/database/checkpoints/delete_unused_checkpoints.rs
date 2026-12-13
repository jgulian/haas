use file_store::{FileStore, StoreFault};
use sqlx::{PgPool, query, query_as};

/// Deletes every checkpoint no one uses again: each abandoned checkpoint, and
/// each committed internal checkpoint no session runs on from. A user
/// checkpoint is never deleted. A checkpoint's files in `file_store` go first,
/// then its row, so one whose files can't all be deleted keeps its row, and a
/// later call deletes the rest. Its rows stay locked until it's done, so
/// workers that call it at once share the checkpoints out.
///
/// Deleting a checkpoint's files leaves every other checkpoint whole, since
/// each holds its own copy, by [`FileStore::copy`], of every file it needs. A
/// running instance reads only the checkpoint its session runs on from, which
/// is never deleted. A save still running into an abandoned checkpoint, after
/// its lease was revoked, may fail, or put files after they're deleted, which
/// then stay.
pub(crate) async fn delete_unused_checkpoints(pool: &PgPool, file_store: &impl FileStore) {
    let mut transaction = pool.begin().await.expect("Postgres is reachable");

    let unused: Vec<(i64, String)> = query_as(
        "SELECT id, file_store_base_location FROM checkpoints AS checkpoint
         WHERE status = 'abandoned'
             OR (status = 'committed'
                 AND NOT requested_by_user
                 AND NOT EXISTS (SELECT FROM sessions WHERE sessions.checkpoint = checkpoint.id))
         FOR UPDATE SKIP LOCKED",
    )
    .fetch_all(&mut *transaction)
    .await
    .expect("Postgres is reachable");

    for (checkpoint, file_store_base_location) in unused {
        if delete_files(file_store, &file_store_base_location)
            .await
            .is_err()
        {
            continue;
        }

        query("DELETE FROM checkpoint_instances WHERE checkpoint = $1")
            .bind(checkpoint)
            .execute(&mut *transaction)
            .await
            .expect("Postgres is reachable");

        query("DELETE FROM checkpoints WHERE id = $1")
            .bind(checkpoint)
            .execute(&mut *transaction)
            .await
            .expect("Postgres is reachable");
    }

    transaction.commit().await.expect("Postgres is reachable");
}

/// Deletes every file under `location` in `file_store`.
async fn delete_files(file_store: &impl FileStore, location: &str) -> Result<(), StoreFault> {
    for key in file_store.list(location).await? {
        file_store.delete(&key).await?;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::fs;

    use file_store::FileStore;
    use file_store::local::LocalFileStore;
    use sqlx::{PgPool, query, query_scalar};

    use crate::database::leases;
    use testing::TestDatabase;

    #[tokio::test]
    async fn deleting_unused_checkpoints_leaves_the_user_s_and_the_running_one_s_files_whole() {
        // Setup
        let test_database = TestDatabase::create().await;
        let pool = PgPool::connect_with(test_database.connect_options.clone())
            .await
            .unwrap();
        crate::database::create_tables(&pool).await;
        let scratch = testing::scratch();
        let file_store = LocalFileStore::open(scratch.path().join("file-store"));
        let layer = scratch.path().join("layer");
        fs::write(&layer, "blocks").unwrap();
        let session = leases::add_session(&pool).await;
        let checkpoints: Vec<i64> = query_scalar(
            "INSERT INTO checkpoints (session, status, requested_by_user)
             VALUES ($1, 'committed', TRUE),
                 ($1, 'committed', FALSE),
                 ($1, 'committed', FALSE),
                 ($1, 'abandoned', FALSE)
             RETURNING id",
        )
        .bind(session)
        .fetch_all(&pool)
        .await
        .unwrap();
        let [user, unused, running, abandoned]: [i64; 4] = checkpoints.try_into().unwrap();
        query("UPDATE sessions SET checkpoint = $2 WHERE id = $1")
            .bind(session)
            .bind(running)
            .execute(&pool)
            .await
            .unwrap();
        let key = |checkpoint: i64| format!("checkpoint/{checkpoint}/1/disk.0");
        for checkpoint in [user, unused, abandoned] {
            file_store.put(&key(checkpoint), &layer).await.unwrap();
        }
        file_store.copy(&key(unused), &key(running)).await.unwrap();

        // Execution
        super::delete_unused_checkpoints(&pool, &file_store).await;

        // Checks
        let kept_files = file_store.list("checkpoint").await.unwrap();
        let mut kept_folders: Vec<String> =
            fs::read_dir(scratch.path().join("file-store/files/checkpoint"))
                .unwrap()
                .map(|folder| folder.unwrap().file_name().into_string().unwrap())
                .collect();
        kept_folders.sort();
        let fetched = scratch.path().join("fetched");
        file_store.fetch(&key(running), &fetched).await.unwrap();
        let kept_checkpoints: Vec<i64> = query_scalar("SELECT id FROM checkpoints ORDER BY id")
            .fetch_all(&pool)
            .await
            .unwrap();
        assert_eq!(kept_files, [key(user), key(running)]);
        assert_eq!(kept_folders, [user.to_string(), running.to_string()]);
        assert_eq!(fs::read_to_string(&fetched).unwrap(), "blocks");
        assert_eq!(kept_checkpoints, [user, running]);
    }
}
