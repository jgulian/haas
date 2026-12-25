use std::collections::{HashMap, HashSet};

use instance_config::{CapabilitiesConfig, InstanceConfig};
use sqlx::types::Json;
use sqlx::{PgExecutor, PgPool, query, query_as, query_scalar};

/// Why instances' capabilities can't be reconfigured.
#[derive(Debug, PartialEq, Eq)]
pub enum ReconfigureError {
    /// One of the instances doesn't exist.
    InstanceNotFound,
    /// An instance was listed more than once.
    InstanceRepeated,
    /// The callback rejected the proposed configuration.
    InvalidConfiguration,
    /// The requested change is incompatible with a saved VM.
    SavedConfiguration,
    /// The instances' session was Unfrozen, so its VMs may be on, either when
    /// the capabilities were read or when the new ones were to be stored.
    SessionUnfrozen,
    /// The instances' session has a fault.
    SessionFaulted,
    /// The selected configurations, membership or checkpoint changed before storage.
    ConfigurationChanged,
}

/// Replaces capabilities together or not at all. The session must be frozen
/// without a fault at both reads and the selected instances and checkpoint
/// must be unchanged. `None` selects the entire session, including membership
/// in that check. The callback must be idempotent and runs outside the
/// transaction.
pub(crate) async fn reconfigure_instances(
    pool: &PgPool,
    session: i64,
    instances: Option<&[u64]>,
    reconfigure: impl FnOnce(&[u64], &mut [CapabilitiesConfig], bool) -> Result<(), ReconfigureError>,
) -> Result<(), ReconfigureError> {
    let given = frozen_instance_configs(pool, session, instances).await?;
    let (ids, configs, checkpoint) = &given;
    let mut reconfigured: Vec<_> = configs
        .iter()
        .map(|config| config.capabilities.clone())
        .collect();
    reconfigure(ids, &mut reconfigured, checkpoint.is_some())?;

    let mut transaction = pool.begin().await.expect("Postgres is reachable");

    let stored = frozen_instance_configs(&mut *transaction, session, instances).await?;
    if stored != given {
        return Err(ReconfigureError::ConfigurationChanged);
    }

    if instances.is_none() {
        // An add may have committed while the joined read waited for the
        // session lock. Under that lock, a fresh count sees it.
        let count: i64 = query_scalar("SELECT count(*) FROM instances WHERE session = $1")
            .bind(session)
            .fetch_one(&mut *transaction)
            .await
            .expect("Postgres is reachable");
        if count as usize != ids.len() {
            return Err(ReconfigureError::ConfigurationChanged);
        }
    }

    let (ids, configs, _) = given;
    for ((instance, config), capabilities) in ids.into_iter().zip(configs).zip(reconfigured) {
        let config = InstanceConfig {
            vm: config.vm,
            capabilities,
        };

        query("UPDATE instances SET config = $3 WHERE session = $1 AND id = $2")
            .bind(session)
            .bind(instance as i64)
            .bind(Json(config))
            .execute(&mut *transaction)
            .await
            .expect("Postgres is reachable");
    }

    transaction.commit().await.expect("Postgres is reachable");

    Ok(())
}

/// A selected instance's ID, whether its session is Frozen and has a fault,
/// the checkpoint the session runs on from, and the instance's configuration.
type InstanceRow = (i64, bool, bool, Option<i64>, Json<InstanceConfig>);

/// Returns distinct IDs, their configurations and the checkpoint they run
/// from, of the Frozen `session`, which has no fault. In a transaction the
/// session and selected instances stay locked.
async fn frozen_instance_configs(
    executor: impl PgExecutor<'_>,
    session: i64,
    instances: Option<&[u64]>,
) -> Result<(Vec<u64>, Vec<InstanceConfig>, Option<i64>), ReconfigureError> {
    if let Some(ids) = instances
        && ids.iter().collect::<HashSet<_>>().len() != ids.len()
    {
        return Err(ReconfigureError::InstanceRepeated);
    }

    let rows: Vec<InstanceRow> = query_as(
        "SELECT instance.id, session.frozen, session.fault IS NOT NULL, session.checkpoint,
             instance.config
         FROM sessions AS session
         JOIN instances AS instance ON instance.session = session.id
         WHERE session.id = $1 AND ($2::bigint[] IS NULL OR instance.id = ANY($2))
         ORDER BY instance.id
         FOR UPDATE OF session, instance",
    )
    .bind(session)
    .bind(instances.map(|ids| ids.iter().map(|&id| id as i64).collect::<Vec<_>>()))
    .fetch_all(executor)
    .await
    .expect("Postgres is reachable");

    if rows.is_empty() || instances.is_some_and(|ids| ids.len() != rows.len()) {
        return Err(ReconfigureError::InstanceNotFound);
    }

    if rows.iter().any(|(_, frozen, _, _, _)| !frozen) {
        return Err(ReconfigureError::SessionUnfrozen);
    }

    if rows.iter().any(|(_, _, faulted, _, _)| *faulted) {
        return Err(ReconfigureError::SessionFaulted);
    }

    let checkpoint = rows[0].3;
    let ids = match instances {
        Some(ids) => ids.to_vec(),
        None => rows.iter().map(|row| row.0 as u64).collect(),
    };
    let mut configs: HashMap<u64, InstanceConfig> = rows
        .into_iter()
        .map(|(id, _, _, _, Json(config))| (id as u64, config))
        .collect();
    let ordered = ids
        .iter()
        .map(|id| {
            configs
                .remove(id)
                .expect("Every distinct listed instance has a row")
        })
        .collect();

    Ok((ids, ordered, checkpoint))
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
            image: PathBuf::from("/images/alpine"),
            resources: firecracker::Resources {
                cpus: NonZeroU16::MIN,
                memory_mib: NonZeroU32::new(1024).unwrap(),
                disk_gib: NonZeroU32::MIN,
            },
            upload: None,
        };
        let config = InstanceConfig {
            vm: vm.clone(),
            capabilities: CapabilitiesConfig::default(),
        };
        let instance = leases::add_instance(&pool, session, &config).await.unwrap();
        let network_relay = NetworkRelayConfig {
            allowed_hosts: vec!["example.com".to_owned()],
            ..NetworkRelayConfig::default()
        };

        // Execution
        let reconfigured = super::reconfigure_instances(
            &pool,
            session,
            Some(&[instance as u64]),
            |_, capabilities, _| {
                capabilities[0].network_relay = network_relay.clone();
                Ok(())
            },
        )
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
                    network_relay,
                    ..CapabilitiesConfig::default()
                },
            }
        );
    }
}
