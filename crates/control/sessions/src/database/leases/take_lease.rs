use sqlx::{PgPool, query, query_as, query_scalar};

use super::{InstanceKind, LEASE_DURATION, TakenLease};

const TAKEABLE_INSTANCE: &str = "
    SELECT
        instance.id,
        instance.session,
        instance.kind
    FROM instances AS instance
    JOIN sessions AS session ON session.id = instance.session
    JOIN workers AS worker ON worker.id = $1
    WHERE instance.ended_reason IS NULL
        AND (instance.worker IS NULL OR instance.lease_expires_at <= now())
        AND (worker.kind = 'workspace') = (instance.kind = 'workspace')
        AND (NOT session.frozen OR EXISTS (
            SELECT FROM checkpoints
            WHERE checkpoints.session = session.id AND checkpoints.status = 'taking'
        ))
        AND CASE instance.kind
            WHEN 'workspace' THEN
                (instance.config->>'memory_gbs')::BIGINT + (
                    SELECT COALESCE(SUM((held.config->>'memory_gbs')::BIGINT), 0)
                    FROM instances AS held
                    WHERE held.worker = worker.id AND held.id <> instance.id
                ) <= worker.memory_gbs
                AND (instance.config->>'cpus')::BIGINT + (
                    SELECT COALESCE(SUM((held.config->>'cpus')::BIGINT), 0)
                    FROM instances AS held
                    WHERE held.worker = worker.id AND held.id <> instance.id
                ) <= worker.cpus
            WHEN 'agent' THEN (
                SELECT COUNT(*)
                FROM instances AS held
                WHERE held.worker = worker.id AND held.id <> instance.id
            ) < worker.memory_gbs
        END
    ORDER BY instance.id
    LIMIT 1
    FOR UPDATE OF instance SKIP LOCKED";

pub async fn take_lease(pool: &PgPool, worker: i64) -> Option<TakenLease> {
    let mut transaction = pool.begin().await.expect("Postgres is reachable");

    query("SELECT FROM workers WHERE id = $1 FOR UPDATE")
        .bind(worker)
        .execute(&mut *transaction)
        .await
        .expect("Postgres is reachable");

    let (instance, session, kind): (i64, i64, InstanceKind) = query_as(TAKEABLE_INSTANCE)
        .bind(worker)
        .fetch_optional(&mut *transaction)
        .await
        .expect("Postgres is reachable")?;

    let fence = query_scalar(
        "UPDATE instances
         SET worker = $2, fence = fence + 1, lease_expires_at = now() + make_interval(secs => $3)
         WHERE id = $1
         RETURNING fence",
    )
    .bind(instance)
    .bind(worker)
    .bind(LEASE_DURATION.as_secs_f64())
    .fetch_one(&mut *transaction)
    .await
    .expect("Postgres is reachable");

    transaction.commit().await.expect("Postgres is reachable");

    Some(TakenLease {
        session,
        target: kind.lease_target(instance),
        fence,
    })
}

#[cfg(test)]
mod tests {
    use std::num::{NonZeroU16, NonZeroU32};

    use sqlx::PgPool;

    use crate::leases;
    use crate::leases::{
        InstanceConfig, LeaseTarget, ModelRequestHandler, SessionMetadata, WorkspaceId,
    };
    use crate::workers;
    use crate::workers::WorkerKind;
    use testing::TestDatabase;

    #[tokio::test]
    async fn taking_a_lease_hands_out_the_free_instance() {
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

        // Execution
        let taken = super::take_lease(&pool, worker).await.unwrap();

        // Checks
        let target = LeaseTarget::Workspace(WorkspaceId(instance as u64));
        assert_eq!(
            (taken.session, taken.target, taken.fence),
            (session, target, 1)
        );
    }
}
