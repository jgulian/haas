use machine::SessionInstance;
use sqlx::{PgPool, query};

use super::LEASE_DURATION;

/// Extends `instance`'s lease to `LEASE_DURATION` from now, if it's still
/// active under `fence`, and gives whether it was: an ended or expired lease
/// isn't brought back.
pub(crate) async fn renew_lease(pool: &PgPool, instance: SessionInstance, fence: i64) -> bool {
    let renewed = query(
        "UPDATE instances
         SET lease_expires_at = now() + make_interval(secs => $4)
         WHERE session = $1
             AND id = $2
             AND fence = $3
             AND worker IS NOT NULL
             AND lease_expires_at > now()",
    )
    .bind(instance.session)
    .bind(instance.id as i64)
    .bind(fence)
    .bind(LEASE_DURATION.as_secs_f64())
    .execute(pool)
    .await
    .expect("Postgres is reachable");

    renewed.rows_affected() == 1
}

#[cfg(test)]
mod tests {
    use std::num::{NonZeroU16, NonZeroU32};
    use std::path::PathBuf;

    use instance_config::{CapabilitiesConfig, InstanceConfig, VmConfig};
    use qemu::Resources;
    use sqlx::PgPool;

    use crate::database::{leases, workers};
    use crate::lease::WorkerConfig;
    use testing::TestDatabase;

    #[tokio::test]
    async fn renewing_a_held_lease_succeeds() {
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
        let renewed = super::renew_lease(&pool, taken.instance, taken.fence).await;

        // Checks
        assert!(renewed);
    }
}
