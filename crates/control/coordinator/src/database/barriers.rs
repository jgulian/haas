use std::time::{SystemTime, UNIX_EPOCH};

use machine::SessionInstance;
use sqlx::{PgConnection, PgPool, query, query_as, query_scalar};

use crate::database::leases;

/// Raises a new barrier on `session` and returns its number, which is one more
/// than the session's last barrier.
pub(crate) async fn raise_barrier(connection: &mut PgConnection, session: i64) -> i64 {
    query_scalar(
        "UPDATE sessions
         SET barrier = barrier + 1, barrier_active = TRUE
         WHERE id = $1
         RETURNING barrier",
    )
    .bind(session)
    .fetch_one(connection)
    .await
    .expect("Postgres is reachable")
}

pub(crate) async fn reach_barrier(
    pool: &PgPool,
    instance: SessionInstance,
    fence: i64,
    reached: i64,
    paused_at: Option<SystemTime>,
) -> bool {
    let mut transaction = pool.begin().await.expect("Postgres is reachable");

    let row: Option<(i64, bool, i64, bool, Option<i64>)> = query_as(
        "SELECT
             session.barrier,
             session.barrier_active,
             instance.fence,
             instance.worker IS NOT NULL AND instance.lease_expires_at > now(),
             instance.reached_barrier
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

    let Some((barrier, barrier_active, current_fence, lease_active, reached_barrier)) = row else {
        return false;
    };
    let session = instance.session;

    if current_fence != fence || !lease_active {
        return false;
    }

    debug_assert_eq!(
        reached, barrier,
        "Instance {instance:?} reaches its session's only live barrier"
    );

    if !barrier_active || reached_barrier == Some(barrier) {
        return false;
    }

    let has_taking_checkpoint: bool = query_scalar(
        "SELECT EXISTS (
             SELECT FROM checkpoints
             WHERE session = $1 AND status = 'taking'
         )",
    )
    .bind(session)
    .fetch_one(&mut *transaction)
    .await
    .expect("Postgres is reachable");

    if has_taking_checkpoint != paused_at.is_some() {
        return false;
    }

    if let Some(paused_at) = paused_at {
        let paused_at_micros = paused_at
            .duration_since(UNIX_EPOCH)
            .expect("An instance pauses after the Unix epoch")
            .as_micros() as i64;

        query(
            "UPDATE checkpoints
             SET resume_at = GREATEST(
                 resume_at,
                 'epoch'::TIMESTAMPTZ + $2::BIGINT * INTERVAL '1 microsecond'
             )
             WHERE session = $1 AND status = 'taking'",
        )
        .bind(session)
        .bind(paused_at_micros)
        .execute(&mut *transaction)
        .await
        .expect("Postgres is reachable");
    }

    query("UPDATE instances SET reached_barrier = $3 WHERE session = $1 AND id = $2")
        .bind(session)
        .bind(instance.id as i64)
        .bind(barrier)
        .execute(&mut *transaction)
        .await
        .expect("Postgres is reachable");

    let every_instance_reached: bool = query_scalar(
        "SELECT NOT EXISTS (
             SELECT FROM instances
             WHERE session = $1
                 AND ended_reason IS NULL
                 AND reached_barrier IS DISTINCT FROM $2
         )",
    )
    .bind(session)
    .bind(barrier)
    .fetch_one(&mut *transaction)
    .await
    .expect("Postgres is reachable");

    if every_instance_reached {
        query("UPDATE sessions SET barrier_active = FALSE WHERE id = $1")
            .bind(session)
            .execute(&mut *transaction)
            .await
            .expect("Postgres is reachable");

        let committed: Option<(i64, bool, Option<String>, i64)> = query_as(
            "UPDATE checkpoints
             SET status = 'committed'
             WHERE session = $1 AND status = 'taking'
             RETURNING
                 id,
                 frozen,
                 fault,
                 (EXTRACT(EPOCH FROM COALESCE(resume_at, now())) * 1000000)::BIGINT",
        )
        .bind(session)
        .fetch_optional(&mut *transaction)
        .await
        .expect("Postgres is reachable");

        match committed {
            Some((_, frozen, fault, _)) if frozen || fault.is_some() => {
                query(
                    "UPDATE sessions
                     SET frozen = TRUE, fault = COALESCE(fault, $2)
                     WHERE id = $1",
                )
                .bind(session)
                .bind(fault)
                .execute(&mut *transaction)
                .await
                .expect("Postgres is reachable");

                query(
                    "UPDATE instances
                     SET worker = NULL,
                         lease_expires_at = NULL,
                         fence = fence + 1,
                         reached_barrier = NULL
                     WHERE session = $1",
                )
                .bind(session)
                .execute(&mut *transaction)
                .await
                .expect("Postgres is reachable");

                query(
                    "SELECT
                         pg_notify('free_lease', ''),
                         pg_notify(
                             'checkpoint',
                             json_build_object(
                                 'BarrierRelease',
                                 json_build_object(
                                     'session', $1::BIGINT,
                                     'frozen', TRUE,
                                     'resume_at_micros', NULL,
                                     'checkpoint', NULL
                                 )
                             )::TEXT
                         )",
                )
                .bind(session)
                .execute(&mut *transaction)
                .await
                .expect("Postgres is reachable");
            }
            Some((checkpoint, _, _, resume_at_micros)) => {
                notify_barrier_run(
                    &mut transaction,
                    session,
                    resume_at_micros,
                    Some(checkpoint),
                )
                .await;
            }
            None => {
                let (checkpoint, resume_at_micros): (Option<i64>, i64) = query_as(
                    "WITH latest AS (
                         SELECT id, resume_at FROM checkpoints
                         WHERE session = $1 AND status = 'committed'
                         ORDER BY id DESC
                         LIMIT 1
                     )
                     SELECT
                         (SELECT id FROM latest),
                         (EXTRACT(EPOCH FROM COALESCE(
                             (SELECT resume_at FROM latest),
                             now()
                         )) * 1000000)::BIGINT",
                )
                .bind(session)
                .fetch_one(&mut *transaction)
                .await
                .expect("Postgres is reachable");

                notify_barrier_run(&mut transaction, session, resume_at_micros, checkpoint).await;
            }
        }
    }

    transaction.commit().await.expect("Postgres is reachable");

    true
}

/// Faults the session of `instance`, which can't reach its session's barrier,
/// with `reason`, as [`leases::revoke_session`] does, if `fence` is still its
/// active lease's. Returns false if it isn't.
pub(crate) async fn fail_barrier(
    pool: &PgPool,
    instance: SessionInstance,
    fence: i64,
    reason: &str,
) -> bool {
    let mut transaction = pool.begin().await.expect("Postgres is reachable");

    let row: Option<(i64, bool)> = query_as(
        "SELECT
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

    let Some((current_fence, lease_active)) = row else {
        return false;
    };
    if current_fence != fence || !lease_active {
        return false;
    }

    leases::revoke_session(&mut transaction, instance.session, Some(reason)).await;

    transaction.commit().await.expect("Postgres is reachable");

    true
}

/// Releases `session`'s instances to run on from `checkpoint`, its latest
/// committed checkpoint, at `resume_at_micros`, with a
/// [`super::checkpoints::CheckpointEvent::BarrierRelease`].
async fn notify_barrier_run(
    connection: &mut PgConnection,
    session: i64,
    resume_at_micros: i64,
    checkpoint: Option<i64>,
) {
    query(
        "SELECT pg_notify(
             'checkpoint',
             json_build_object(
                 'BarrierRelease',
                 json_build_object(
                     'session', $1::BIGINT,
                     'frozen', FALSE,
                     'resume_at_micros', $2::BIGINT,
                     'checkpoint', $3::BIGINT
                 )
             )::TEXT
         )",
    )
    .bind(session)
    .bind(resume_at_micros)
    .bind(checkpoint)
    .execute(connection)
    .await
    .expect("Postgres is reachable");
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, UNIX_EPOCH};

    use futures_util::StreamExt;
    use machine::SessionInstance;
    use sqlx::{PgPool, query, query_scalar};

    use crate::database::checkpoints::{self, CheckpointEvent};
    use testing::TestDatabase;

    #[tokio::test]
    async fn committing_a_checkpoint_runs_its_session_on_from_it() {
        // Setup
        let test_database = TestDatabase::create().await;
        let pool = PgPool::connect_with(test_database.connect_options.clone())
            .await
            .unwrap();
        crate::database::create_tables(&pool).await;
        let worker: i64 = query_scalar(
            "INSERT INTO workers (
                 address, firecracker_memory_gb, firecracker_cpus, qemu_memory_gb, qemu_cpus
             )
             VALUES ('worker:1', 0, 0, 0, 0)
             RETURNING id",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        let session: i64 = query_scalar(
            "INSERT INTO sessions (frozen, barrier, barrier_active)
             VALUES (FALSE, 1, TRUE)
             RETURNING id",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        query(
            "INSERT INTO instances (session, id, kind, config, worker, lease_expires_at)
             VALUES ($1, 1, 'qemu', '{}', $2, now() + INTERVAL '1 minute')",
        )
        .bind(session)
        .bind(worker)
        .execute(&pool)
        .await
        .unwrap();
        let checkpoint: i64 =
            query_scalar("INSERT INTO checkpoints (session) VALUES ($1) RETURNING id")
                .bind(session)
                .fetch_one(&pool)
                .await
                .unwrap();
        let mut events = checkpoints::listen_for_checkpoint_events(&pool).await;

        // Execution
        let paused_at = UNIX_EPOCH + Duration::from_secs(60);
        let instance = SessionInstance { session, id: 1 };
        super::reach_barrier(&pool, instance, 0, 1, Some(paused_at)).await;
        let released = events.next().await;

        // Checks
        assert_eq!(
            released,
            Some(CheckpointEvent::BarrierRelease {
                session,
                frozen: false,
                resume_at_micros: Some(60_000_000),
                checkpoint: Some(checkpoint),
            })
        );
    }
}
