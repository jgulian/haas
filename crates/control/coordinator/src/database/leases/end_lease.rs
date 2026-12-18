use machine::SessionInstance;
use sqlx::{PgPool, query};

use super::{EndReason, NOTIFY_FREE_LEASE};

/// Ends `instance`'s lease if `fence` is still its fence. An instance that ends
/// with an error also abandons its session's taking checkpoint, since its part
/// of it will never come.
pub(crate) async fn end_lease(
    pool: &PgPool,
    instance: SessionInstance,
    fence: i64,
    reason: &EndReason,
) {
    let ended_reason = match reason {
        EndReason::CouldNotStart(error) | EndReason::Faulted(error) => Some(error.as_str()),
        EndReason::Frozen | EndReason::Restored | EndReason::Lost => None,
    };

    let mut transaction = pool.begin().await.expect("Postgres is reachable");

    let ended = query(
        "UPDATE instances
         SET worker = NULL, lease_expires_at = NULL, ended_reason = $4
         WHERE session = $1 AND id = $2 AND fence = $3",
    )
    .bind(instance.session)
    .bind(instance.id as i64)
    .bind(fence)
    .bind(ended_reason)
    .execute(&mut *transaction)
    .await
    .expect("Postgres is reachable");

    if ended.rows_affected() == 0 {
        return;
    }

    if ended_reason.is_some() {
        query(
            "UPDATE checkpoints SET status = 'abandoned'
             WHERE session = $1 AND status = 'taking'",
        )
        .bind(instance.session)
        .execute(&mut *transaction)
        .await
        .expect("Postgres is reachable");
    }

    query(NOTIFY_FREE_LEASE)
        .execute(&mut *transaction)
        .await
        .expect("Postgres is reachable");

    transaction.commit().await.expect("Postgres is reachable");
}

#[cfg(test)]
mod tests {
    use std::num::{NonZeroU16, NonZeroU32};
    use std::path::PathBuf;

    use instance_config::{CapabilitiesConfig, InstanceConfig, VmConfig};
    use qemu::Resources;
    use sqlx::{PgPool, query_scalar};

    use crate::database::leases::{self, EndReason};
    use crate::database::workers;
    use crate::lease::WorkerConfig;
    use testing::TestDatabase;

    #[tokio::test]
    async fn ending_a_frozen_lease_frees_its_instance() {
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
        leases::add_instance(
            &pool,
            session,
            &InstanceConfig {
                vm: VmConfig::Qemu {
                    image: PathBuf::from("/images/alpine"),
                    resources: Resources {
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
        let taken = leases::take_lease(&pool, worker).await.unwrap();

        // Execution
        super::end_lease(&pool, taken.instance, taken.fence, &EndReason::Frozen).await;

        // Checks
        let instance_worker: Option<i64> =
            query_scalar("SELECT worker FROM instances WHERE session = $1 AND id = $2")
                .bind(taken.instance.session)
                .bind(taken.instance.id as i64)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(instance_worker, None);
    }
}
