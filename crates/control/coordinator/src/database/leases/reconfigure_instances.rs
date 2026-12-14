use std::collections::{HashMap, HashSet};

use instance_config::{CapabilitiesConfig, InstanceConfig};
use sqlx::types::Json;
use sqlx::{PgExecutor, PgPool, query, query_as};

/// Why instances' capabilities can't be reconfigured.
#[derive(Debug, PartialEq, Eq)]
pub enum ReconfigureError {
    /// One of the instances doesn't exist.
    InstanceNotFound,
    /// An instance was listed more than once.
    InstanceRepeated,
    /// The instances' session was Unfrozen, so its VMs may be on, either when
    /// the capabilities were read or when the new ones were to be stored.
    SessionUnfrozen,
    /// An instance's configuration changed between the time it was read and the
    /// time the new capabilities were to be stored.
    ConfigurationChanged,
}

/// Replaces the capabilities of `session`'s `instances` with what
/// `reconfigure` makes of their current ones, both in the order of
/// `instances`. The new capabilities are stored together or not at all, and
/// only if the session is Frozen both before and after `reconfigure` runs and
/// the configurations `reconfigure` was given are still the stored ones,
/// so a reconfigure never overwrites another's change. No transaction is open
/// while `reconfigure` runs.
///
/// `reconfigure` must be idempotent: given capabilities it returned, it returns
/// them unchanged, so a request that is sent again leaves the configurations as
/// they are.
pub(crate) async fn reconfigure_instances<const N: usize>(
    pool: &PgPool,
    session: i64,
    instances: [i64; N],
    reconfigure: impl FnOnce([CapabilitiesConfig; N]) -> [CapabilitiesConfig; N],
) -> Result<(), ReconfigureError> {
    let given = frozen_instance_configs(pool, session, instances).await?;
    let reconfigured = reconfigure(given.clone().map(|config| config.capabilities));

    let mut transaction = pool.begin().await.expect("Postgres is reachable");

    let stored = frozen_instance_configs(&mut *transaction, session, instances).await?;
    if stored != given {
        return Err(ReconfigureError::ConfigurationChanged);
    }

    for ((instance, config), capabilities) in instances.into_iter().zip(given).zip(reconfigured) {
        let config = InstanceConfig {
            vm: config.vm,
            capabilities,
        };

        query("UPDATE instances SET config = $3 WHERE session = $1 AND id = $2")
            .bind(session)
            .bind(instance)
            .bind(Json(config))
            .execute(&mut *transaction)
            .await
            .expect("Postgres is reachable");
    }

    transaction.commit().await.expect("Postgres is reachable");

    Ok(())
}

/// The stored configurations of `instances`, in their order, which are distinct
/// instances of the Frozen `session`. The session and the instances stay locked
/// until `executor`'s transaction ends, so inside one the session stays Frozen
/// and the configurations stay the stored ones.
async fn frozen_instance_configs<const N: usize>(
    executor: impl PgExecutor<'_>,
    session: i64,
    instances: [i64; N],
) -> Result<[InstanceConfig; N], ReconfigureError> {
    if HashSet::from(instances).len() != N {
        return Err(ReconfigureError::InstanceRepeated);
    }

    let rows: Vec<(i64, bool, Json<InstanceConfig>)> = query_as(
        "SELECT instance.id, session.frozen, instance.config
         FROM sessions AS session
         JOIN instances AS instance ON instance.session = session.id
         WHERE session.id = $1 AND instance.id = ANY($2)
         ORDER BY instance.id
         FOR UPDATE OF session, instance",
    )
    .bind(session)
    .bind(instances.as_slice())
    .fetch_all(executor)
    .await
    .expect("Postgres is reachable");

    if rows.len() != N {
        return Err(ReconfigureError::InstanceNotFound);
    }

    if rows.iter().any(|(_, frozen, _)| !frozen) {
        return Err(ReconfigureError::SessionUnfrozen);
    }

    let mut configs: HashMap<i64, InstanceConfig> = rows
        .into_iter()
        .map(|(instance, _, Json(config))| (instance, config))
        .collect();

    Ok(instances.map(|instance| {
        configs
            .remove(&instance)
            .expect("Every distinct listed instance has a row")
    }))
}

#[cfg(test)]
mod tests {
    use std::num::{NonZeroU16, NonZeroU32};
    use std::path::PathBuf;

    use instance_config::{CapabilitiesConfig, InstanceConfig, VmConfig};
    use machine::SessionInstance;
    use network_relay::NetworkRelayConfig;
    use sqlx::PgPool;

    use crate::database::{leases, reads};
    use testing::TestDatabase;

    #[tokio::test]
    async fn reconfiguring_instances_stores_the_capabilities_the_closure_returns() {
        // Setup
        let test_database = TestDatabase::create().await;
        let pool = PgPool::connect_with(test_database.connect_options.clone())
            .await
            .unwrap();
        crate::database::create_tables(&pool).await;
        let session = leases::add_session(&pool).await;
        let vm = VmConfig::Firecracker {
            image: PathBuf::from("/images/alpine-firecracker"),
            resources: firecracker::Resources {
                cpus: NonZeroU16::MIN,
                memory_mib: NonZeroU32::new(1024).unwrap(),
                disk_gib: NonZeroU32::MIN,
            },
        };
        let config = InstanceConfig {
            vm: vm.clone(),
            capabilities: CapabilitiesConfig::default(),
        };
        let instance = leases::add_instance(&pool, session, &config).await.unwrap();

        // Execution
        let reconfigured =
            super::reconfigure_instances(&pool, session, [instance], |[capabilities]| {
                [CapabilitiesConfig {
                    network_relay: Some(NetworkRelayConfig::default()),
                    ..capabilities
                }]
            })
            .await;

        // Checks
        assert_eq!(reconfigured, Ok(()));
        assert_eq!(
            reads::instance_config(
                &pool,
                SessionInstance {
                    session,
                    id: instance as usize
                }
            )
            .await,
            InstanceConfig {
                vm,
                capabilities: CapabilitiesConfig {
                    network_relay: Some(NetworkRelayConfig::default()),
                    ..CapabilitiesConfig::default()
                },
            }
        );
    }
}
