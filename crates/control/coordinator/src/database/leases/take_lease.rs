use machine::SessionInstance;
use sqlx::{PgPool, query, query_as, query_scalar};

use super::{InstanceKind, LEASE_DURATION, TakenLease};
use crate::lease::Lease;

/// The first instance, by session and ID, that the worker `$1` can take. An
/// instance fits on the worker when the memory and CPUs its VM's resources
/// name, added to those of every instance of its kind the worker holds, are
/// within what the worker has for that kind.
const TAKEABLE_INSTANCE: &str = "
    SELECT
        instance.session,
        instance.id,
        instance.kind,
        session.barrier
    FROM instances AS instance
    JOIN sessions AS session ON session.id = instance.session
    JOIN workers AS worker ON worker.id = $1
    WHERE instance.ended_reason IS NULL
        AND (instance.worker IS NULL OR instance.lease_expires_at <= now())
        AND (NOT session.frozen OR EXISTS (
            SELECT FROM checkpoints
            WHERE checkpoints.session = session.id AND checkpoints.status = 'taking'
        ))
        AND (
            SELECT
                SUM((resources->>'memory_mib')::BIGINT) <= 1024 * CASE instance.kind
                    WHEN 'qemu' THEN worker.qemu_memory_gb
                    WHEN 'firecracker' THEN worker.firecracker_memory_gb
                END
                AND SUM((resources->>'cpus')::BIGINT) <= CASE instance.kind
                    WHEN 'qemu' THEN worker.qemu_cpus
                    WHEN 'firecracker' THEN worker.firecracker_cpus
                END
            FROM instances AS held,
                jsonb_path_query_first(held.config, '$.vm.*.resources') AS resources
            WHERE (held.session, held.id) = (instance.session, instance.id)
                OR (held.worker = worker.id AND held.kind = instance.kind)
        )
    ORDER BY instance.session, instance.id
    LIMIT 1
    FOR UPDATE OF instance SKIP LOCKED";

pub(crate) async fn take_lease(pool: &PgPool, worker: i64) -> Option<TakenLease> {
    let mut transaction = pool.begin().await.expect("Postgres is reachable");

    query("SELECT FROM workers WHERE id = $1 FOR UPDATE")
        .bind(worker)
        .execute(&mut *transaction)
        .await
        .expect("Postgres is reachable");

    let (session, id, kind, barrier): (i64, i64, InstanceKind, i64) = query_as(TAKEABLE_INSTANCE)
        .bind(worker)
        .fetch_optional(&mut *transaction)
        .await
        .expect("Postgres is reachable")?;

    let fence = query_scalar(
        "UPDATE instances
         SET worker = $3, fence = fence + 1, lease_expires_at = now() + make_interval(secs => $4)
         WHERE session = $1 AND id = $2
         RETURNING fence",
    )
    .bind(session)
    .bind(id)
    .bind(worker)
    .bind(LEASE_DURATION.as_secs_f64())
    .fetch_one(&mut *transaction)
    .await
    .expect("Postgres is reachable");

    transaction.commit().await.expect("Postgres is reachable");

    let instance = SessionInstance {
        session,
        id: id as usize,
    };

    Some(TakenLease {
        lease: Lease { instance, fence },
        kind,
        barrier,
    })
}

#[cfg(test)]
mod tests {
    use std::num::{NonZeroU16, NonZeroU32};
    use std::path::PathBuf;

    use instance_config::{CapabilitiesConfig, InstanceConfig, VmConfig};
    use sqlx::PgPool;

    use crate::database::leases::{self, InstanceKind};
    use crate::database::workers;
    use crate::lease::WorkerConfig;
    use testing::TestDatabase;

    #[tokio::test]
    async fn taking_a_lease_hands_out_the_free_instance() {
        // Setup
        let test_database = TestDatabase::create().await;
        let pool = PgPool::connect_with(test_database.connect_options.clone())
            .await
            .unwrap();
        crate::database::create_tables(&pool).await;
        let (certificate, key) = testing::tunnel_certificate();
        let worker = workers::register_worker(
            &pool,
            &WorkerConfig {
                firecracker_memory_gb: 0,
                firecracker_cpus: 0,
                qemu_memory_gb: 4,
                qemu_cpus: 4,
                address: None,
                certificate,
                key: key.into(),
            },
            "worker:1",
        )
        .await;
        let session = leases::add_session(&pool).await;
        let instance = leases::add_instance(
            &pool,
            session,
            &InstanceConfig {
                vm: VmConfig::Qemu {
                    image: PathBuf::from("/images/alpine"),
                    resources: qemu::Resources {
                        cpus: NonZeroU16::new(4).unwrap(),
                        memory_mib: NonZeroU32::new(4096).unwrap(),
                        disk_gib: NonZeroU32::MIN,
                    },
                    upload: None,
                },
                capabilities: CapabilitiesConfig::default(),
            },
        )
        .await
        .unwrap();
        leases::unfreeze_session(&pool, session).await.unwrap();

        // Execution
        let taken = super::take_lease(&pool, worker).await.unwrap();

        // Checks
        assert_eq!(
            (
                taken.lease.instance.session,
                taken.lease.instance.id as i64,
                taken.kind,
                taken.lease.fence
            ),
            (session, instance, InstanceKind::Qemu, 1)
        );
    }

    #[tokio::test]
    async fn a_worker_takes_no_firecracker_instance_beyond_its_firecracker_memory() {
        // Setup
        let test_database = TestDatabase::create().await;
        let pool = PgPool::connect_with(test_database.connect_options.clone())
            .await
            .unwrap();
        crate::database::create_tables(&pool).await;
        let (certificate, key) = testing::tunnel_certificate();
        let worker = workers::register_worker(
            &pool,
            &WorkerConfig {
                firecracker_memory_gb: 1,
                firecracker_cpus: 2,
                qemu_memory_gb: 0,
                qemu_cpus: 0,
                address: None,
                certificate,
                key: key.into(),
            },
            "worker:1",
        )
        .await;
        let session = leases::add_session(&pool).await;
        let config = InstanceConfig {
            vm: VmConfig::Firecracker {
                image: PathBuf::from("/images/alpine"),
                resources: firecracker::Resources {
                    cpus: NonZeroU16::MIN,
                    memory_mib: NonZeroU32::new(1024).unwrap(),
                    disk_gib: NonZeroU32::MIN,
                },
                upload: None,
            },
            capabilities: CapabilitiesConfig::default(),
        };
        let first = leases::add_instance(&pool, session, &config).await.unwrap();
        leases::add_instance(&pool, session, &config).await.unwrap();
        leases::unfreeze_session(&pool, session).await.unwrap();

        // Execution
        let first_taken = super::take_lease(&pool, worker).await;
        let second_taken = super::take_lease(&pool, worker).await;

        // Checks
        assert_eq!(
            (
                first_taken.map(|taken| taken.lease.instance.id as i64),
                second_taken.map(|taken| taken.lease.instance.id as i64)
            ),
            (Some(first), None)
        );
    }
}
