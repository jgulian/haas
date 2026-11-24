use sqlx::{PgPool, query, query_scalar};

use super::{EndReason, NOTIFY_FREE_LEASE};

/// Ends `instance`'s lease if `fence` is still its fence. An instance that ends
/// with an error also abandons its session's taking checkpoint, since its part
/// of it will never come.
pub(crate) async fn end_lease(pool: &PgPool, instance: i64, fence: i64, reason: &EndReason) {
    let ended_reason = match reason {
        EndReason::CouldNotStart(error) | EndReason::Faulted(error) => Some(error.as_str()),
        EndReason::Frozen | EndReason::Restored | EndReason::Lost => None,
    };

    let mut transaction = pool.begin().await.expect("Postgres is reachable");

    let session: Option<i64> = query_scalar(
        "UPDATE instances
         SET worker = NULL, lease_expires_at = NULL, ended_reason = $3
         WHERE id = $1 AND fence = $2
         RETURNING session",
    )
    .bind(instance)
    .bind(fence)
    .bind(ended_reason)
    .fetch_optional(&mut *transaction)
    .await
    .expect("Postgres is reachable");

    let Some(session) = session else {
        return;
    };

    if ended_reason.is_some() {
        query(
            "UPDATE checkpoints SET status = 'abandoned'
             WHERE session = $1 AND status = 'taking'",
        )
        .bind(session)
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
                firecracker_instances: 0,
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
                    image: PathBuf::from("/images/alpine-qemu"),
                    resources: Resources {
                        cpus: NonZeroU16::new(4).unwrap(),
                        memory_mib: NonZeroU32::new(4096).unwrap(),
                        disk_gib: NonZeroU32::MIN,
                    },
                },
                capabilities: CapabilitiesConfig::default(),
            },
        )
        .await
        .unwrap();
        leases::unfreeze_session(&pool, session).await.unwrap();
        let taken = leases::take_lease(&pool, worker).await.unwrap();

        // Execution
        super::end_lease(&pool, instance, taken.fence, &EndReason::Frozen).await;

        // Checks
        let instance_worker: Option<i64> =
            query_scalar("SELECT worker FROM instances WHERE id = $1")
                .bind(instance)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(instance_worker, None);
    }
}
