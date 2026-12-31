use sqlx::{PgPool, query};

use super::NOTIFY_FREE_LEASE;
use crate::lease::Lease;

/// Ends `lease` if it's still its instance's last, so the instance can be
/// leased again.
pub(crate) async fn end_lease(pool: &PgPool, lease: Lease) {
    let Lease { instance, fence } = lease;

    let mut transaction = pool.begin().await.expect("Postgres is reachable");

    let ended = query(
        "UPDATE instances
         SET worker = NULL, lease_expires_at = NULL
         WHERE session = $1 AND id = $2 AND fence = $3",
    )
    .bind(instance.session)
    .bind(instance.id as i64)
    .bind(fence)
    .execute(&mut *transaction)
    .await
    .expect("Postgres is reachable");

    if ended.rows_affected() == 0 {
        return;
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

    use crate::database::leases;
    use crate::database::workers;
    use crate::lease::WorkerConfig;
    use testing::TestDatabase;

    #[tokio::test]
    async fn ending_a_lease_frees_its_instance() {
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
        super::end_lease(&pool, taken.lease).await;

        // Checks
        let instance_worker: Option<i64> =
            query_scalar("SELECT worker FROM instances WHERE session = $1 AND id = $2")
                .bind(taken.lease.instance.session)
                .bind(taken.lease.instance.id as i64)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(instance_worker, None);
    }
}
