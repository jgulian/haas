use std::time::{SystemTime, UNIX_EPOCH};

use sqlx::{PgPool, query, query_scalar};

use super::{CheckpointError, CheckpointStatus};

/// Records that `instance`, under the lease `fence`, has its part of `checkpoint`. The checkpoint
/// commits once every live instance in its session has registered in it.
pub async fn register_checkpoint(
    pool: &PgPool,
    instance: i64,
    fence: i64,
    checkpoint: i64,
    paused_at: SystemTime,
) -> Result<(), CheckpointError> {
    let paused_at_micros = paused_at
        .duration_since(UNIX_EPOCH)
        .expect("A participant pauses after the Unix epoch")
        .as_micros() as i64;

    let mut transaction = pool.begin().await.expect("Postgres is reachable");

    let current_fence: i64 = query_scalar("SELECT fence FROM instances WHERE id = $1 FOR UPDATE")
        .bind(instance)
        .fetch_one(&mut *transaction)
        .await
        .expect("Postgres is reachable");

    if current_fence != fence {
        return Err(CheckpointError::LeaseLost);
    }

    let status: CheckpointStatus =
        query_scalar("SELECT status FROM checkpoints WHERE id = $1 FOR UPDATE")
            .bind(checkpoint)
            .fetch_one(&mut *transaction)
            .await
            .expect("Postgres is reachable");

    if status == CheckpointStatus::Abandoned {
        return Err(CheckpointError::Abandoned);
    }

    query("UPDATE instances SET last_checkpoint = $2 WHERE id = $1")
        .bind(instance)
        .bind(checkpoint)
        .execute(&mut *transaction)
        .await
        .expect("Postgres is reachable");

    query(
        "UPDATE checkpoints
         SET resume_at = GREATEST(
             resume_at,
             'epoch'::TIMESTAMPTZ + $2::BIGINT * INTERVAL '1 microsecond'
         )
         WHERE id = $1",
    )
    .bind(checkpoint)
    .bind(paused_at_micros)
    .execute(&mut *transaction)
    .await
    .expect("Postgres is reachable");

    query(
        "WITH committed_checkpoint AS (
             UPDATE checkpoints
             SET status = 'committed'
             WHERE id = $1
                 AND status = 'taking'
                 AND NOT EXISTS (
                     SELECT FROM instances
                     WHERE instances.session = checkpoints.session
                         AND instances.ended_reason IS NULL
                         AND instances.last_checkpoint IS DISTINCT FROM checkpoints.id
                 )
             RETURNING session, resume_at
         )
         SELECT pg_notify(
             'checkpoint',
             json_build_object(
                 'Committed',
                 json_build_object(
                     'session', sessions.id,
                     'checkpoint', $1::BIGINT,
                     'frozen', sessions.frozen,
                     'resume_at', json_build_object(
                         'secs_since_epoch', floor(EXTRACT(EPOCH FROM resume_at))::BIGINT,
                         'nanos_since_epoch',
                             (EXTRACT(EPOCH FROM resume_at) % 1 * 1000000000)::BIGINT
                     )
                 )
             )::TEXT
         )
         FROM committed_checkpoint
         JOIN sessions ON sessions.id = committed_checkpoint.session",
    )
    .bind(checkpoint)
    .execute(&mut *transaction)
    .await
    .expect("Postgres is reachable");

    transaction.commit().await.expect("Postgres is reachable");

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::num::{NonZeroU16, NonZeroU32};
    use std::time::{Duration, UNIX_EPOCH};

    use futures_util::StreamExt;
    use sqlx::{PgPool, query_scalar};

    use crate::checkpoints;
    use crate::checkpoints::CheckpointEvent;
    use crate::leases;
    use crate::leases::{InstanceConfig, ModelRequestHandler, SessionMetadata};
    use crate::workers;
    use crate::workers::WorkerKind;
    use testing::TestDatabase;

    #[tokio::test]
    async fn registering_the_only_instance_commits_the_checkpoint() {
        // Setup
        let test_database = TestDatabase::create().await;
        let pool = PgPool::connect_with(test_database.connect_options.clone())
            .await
            .unwrap();
        crate::database::create_tables(&pool).await;
        let worker = workers::register_worker(
            &pool,
            WorkerKind::Workspace {
                memory_gbs: 4,
                cpus: 4,
            },
            "workspace:1",
        )
        .await;
        let session = leases::add_session(
            &pool,
            &SessionMetadata {
                harness_model: "open-test-model".into(),
                reasoning_effort: None,
                context_window: 272000,
                tools: Vec::new(),
                model_request_handler: ModelRequestHandler::Remote {
                    url: "http://localhost/v1/responses".into(),
                    credentials: "test".into(),
                },
            },
        )
        .await;
        let instance = leases::add_instance(
            &pool,
            session,
            &InstanceConfig::Workspace {
                memory_gbs: NonZeroU16::new(4).unwrap(),
                cpus: NonZeroU16::new(4).unwrap(),
                disk_gbs: NonZeroU32::MIN,
            },
        )
        .await
        .unwrap();
        let taken = leases::take_lease(&pool, worker).await.unwrap();
        let checkpoint: i64 = query_scalar("SELECT id FROM checkpoints WHERE session = $1")
            .bind(session)
            .fetch_one(&pool)
            .await
            .unwrap();

        // Execution
        let registered =
            super::register_checkpoint(&pool, instance, taken.fence, checkpoint, UNIX_EPOCH).await;

        // Checks
        let status: String = query_scalar("SELECT status::TEXT FROM checkpoints WHERE id = $1")
            .bind(checkpoint)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(registered, Ok(()));
        assert_eq!(status, "committed");
    }

    #[tokio::test]
    async fn a_checkpoint_is_committed_only_after_every_instance_registers_it() {
        // Setup
        let test_database = TestDatabase::create().await;
        let pool = PgPool::connect_with(test_database.connect_options.clone())
            .await
            .unwrap();
        crate::database::create_tables(&pool).await;
        let session: i64 = query_scalar(
            r#"INSERT INTO sessions (metadata) VALUES ('{"harness_model": "open-test-model", "context_window": 272000, "tools": [], "model_request_handler": {"remote": {"url": "http://localhost/v1/responses", "credentials": "test"}}}') RETURNING id"#,
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        let workspace = leases::add_instance(
            &pool,
            session,
            &InstanceConfig::Workspace {
                memory_gbs: NonZeroU16::new(4).unwrap(),
                cpus: NonZeroU16::new(4).unwrap(),
                disk_gbs: NonZeroU32::MIN,
            },
        )
        .await
        .unwrap();
        let agent = leases::add_instance(&pool, session, &InstanceConfig::Agent)
            .await
            .unwrap();
        let mut checkpoint_events = checkpoints::listen_for_checkpoint_events(&pool).await;

        // Execution
        checkpoints::request_checkpoint(&pool, session, false).await;
        let requested = checkpoint_events.next().await.unwrap();
        let checkpoint: i64 = query_scalar("SELECT id FROM checkpoints WHERE session = $1")
            .bind(session)
            .fetch_one(&pool)
            .await
            .unwrap();

        super::register_checkpoint(
            &pool,
            workspace,
            0,
            checkpoint,
            UNIX_EPOCH + Duration::from_secs(120),
        )
        .await
        .unwrap();
        let status_after_first_register: String =
            query_scalar("SELECT status::TEXT FROM checkpoints WHERE id = $1")
                .bind(checkpoint)
                .fetch_one(&pool)
                .await
                .unwrap();

        super::register_checkpoint(
            &pool,
            agent,
            0,
            checkpoint,
            UNIX_EPOCH + Duration::from_secs(60),
        )
        .await
        .unwrap();
        let committed = checkpoint_events.next().await.unwrap();

        // Checks
        assert_eq!(
            requested,
            CheckpointEvent::Requested {
                session,
                checkpoint,
                frozen: false,
                file_store_base_location: format!("{session}/checkpoint/{checkpoint}"),
            }
        );
        assert_eq!(status_after_first_register, "taking");
        assert_eq!(
            committed,
            CheckpointEvent::Committed {
                session,
                checkpoint,
                frozen: false,
                resume_at: UNIX_EPOCH + Duration::from_secs(120),
            }
        );
    }
}
