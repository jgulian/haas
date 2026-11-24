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
    /// The instances aren't all in one session.
    DifferentSessions,
    /// The instances' session was Unfrozen, so its VMs may be on, either when
    /// the capabilities were read or when the new ones were to be stored.
    SessionUnfrozen,
    /// An instance's configuration changed between the time it was read and the
    /// time the new capabilities were to be stored.
    ConfigurationChanged,
}

/// Replaces the capabilities of `instances`, which are in one session, with
/// what `reconfigure` makes of their current ones, both in the order of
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
    instances: [i64; N],
    reconfigure: impl FnOnce([CapabilitiesConfig; N]) -> [CapabilitiesConfig; N],
) -> Result<(), ReconfigureError> {
    let given = frozen_instance_configs(pool, instances).await?;
    let reconfigured = reconfigure(given.clone().map(|config| config.capabilities));

    let mut transaction = pool.begin().await.expect("Postgres is reachable");

    let stored = frozen_instance_configs(&mut *transaction, instances).await?;
    if stored != given {
        return Err(ReconfigureError::ConfigurationChanged);
    }

    for ((instance, config), capabilities) in instances.into_iter().zip(given).zip(reconfigured) {
        let config = InstanceConfig {
            vm: config.vm,
            capabilities,
        };

        query("UPDATE instances SET config = $2 WHERE id = $1")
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
/// instances of one Frozen session. The session and the instances stay locked
/// until `executor`'s transaction ends, so inside one the session stays Frozen
/// and the configurations stay the stored ones.
async fn frozen_instance_configs<const N: usize>(
    executor: impl PgExecutor<'_>,
    instances: [i64; N],
) -> Result<[InstanceConfig; N], ReconfigureError> {
    if HashSet::from(instances).len() != N {
        return Err(ReconfigureError::InstanceRepeated);
    }

    let rows: Vec<(i64, i64, bool, Json<InstanceConfig>)> = query_as(
        "SELECT instance.id, session.id, session.frozen, instance.config
         FROM sessions AS session
         JOIN instances AS instance ON instance.session = session.id
         WHERE instance.id = ANY($1)
         ORDER BY instance.id
         FOR UPDATE OF session, instance",
    )
    .bind(instances.as_slice())
    .fetch_all(executor)
    .await
    .expect("Postgres is reachable");

    if rows.len() != N {
        return Err(ReconfigureError::InstanceNotFound);
    }

    let sessions: HashSet<i64> = rows.iter().map(|(_, session, _, _)| *session).collect();
    if sessions.len() > 1 {
        return Err(ReconfigureError::DifferentSessions);
    }

    if rows.iter().any(|(_, _, frozen, _)| !frozen) {
        return Err(ReconfigureError::SessionUnfrozen);
    }

    let mut configs: HashMap<i64, InstanceConfig> = rows
        .into_iter()
        .map(|(instance, _, _, Json(config))| (instance, config))
        .collect();

    Ok(instances.map(|instance| {
        configs
            .remove(&instance)
            .expect("Every distinct listed instance has a row")
    }))
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use instance_config::{CapabilitiesConfig, InstanceConfig, VmConfig};
    use network_relay::NetworkRelayConfig;
    use sqlx::PgPool;

    use super::ReconfigureError;
    use crate::database::{leases, reads};
    use testing::TestDatabase;

    #[tokio::test]
    async fn reconfiguring_instances_of_different_sessions_is_rejected() {
        // Setup
        let test_database = TestDatabase::create().await;
        let pool = PgPool::connect_with(test_database.connect_options.clone())
            .await
            .unwrap();
        crate::database::create_tables(&pool).await;
        let config = InstanceConfig {
            vm: VmConfig::Firecracker {
                image: PathBuf::from("/images/alpine-firecracker"),
            },
            capabilities: CapabilitiesConfig::default(),
        };
        let session = leases::add_session(&pool).await;
        let instance = leases::add_instance(&pool, session, &config).await.unwrap();
        let other_session = leases::add_session(&pool).await;
        let other_instance = leases::add_instance(&pool, other_session, &config)
            .await
            .unwrap();

        // Execution
        let reconfigured =
            super::reconfigure_instances(&pool, [instance, other_instance], |capabilities| {
                capabilities
            })
            .await;

        // Checks
        assert_eq!(reconfigured, Err(ReconfigureError::DifferentSessions));
    }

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
        };
        let config = InstanceConfig {
            vm: vm.clone(),
            capabilities: CapabilitiesConfig::default(),
        };
        let instance = leases::add_instance(&pool, session, &config).await.unwrap();

        // Execution
        let reconfigured = super::reconfigure_instances(&pool, [instance], |[capabilities]| {
            [CapabilitiesConfig {
                network_relay: Some(NetworkRelayConfig::default()),
                ..capabilities
            }]
        })
        .await;

        // Checks
        assert_eq!(reconfigured, Ok(()));
        assert_eq!(
            reads::instance_config(&pool, instance).await,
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
