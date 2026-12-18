use instance_config::InstanceConfig;
use sqlx::types::Json;
use sqlx::{PgPool, query_as, query_scalar};

use super::{InstanceKind, SessionError};

/// Adds an instance with `config` to the Frozen `session`, and gives its ID,
/// the session's next ([`machine::SessionInstance`]). A session with a fault
/// takes no instance. The session's row is
/// locked until the instance is added, so concurrent adds to it take turns,
/// and each takes its own ID.
pub(crate) async fn add_instance(
    pool: &PgPool,
    session: i64,
    config: &InstanceConfig,
) -> Result<i64, SessionError> {
    let mut transaction = pool.begin().await.expect("Postgres is reachable");

    let state: Option<(bool, bool)> =
        query_as("SELECT frozen, fault IS NOT NULL FROM sessions WHERE id = $1 FOR UPDATE")
            .bind(session)
            .fetch_optional(&mut *transaction)
            .await
            .expect("Postgres is reachable");

    match state {
        None => return Err(SessionError::NotFound),
        Some((false, _)) => return Err(SessionError::NotFrozen),
        Some((true, true)) => return Err(SessionError::Faulted),
        Some((true, false)) => {}
    }

    // TODO: Temporary networking workaround until we decide where it belongs.
    // A new member inherits the shared map without claiming an address.
    let member: Option<Json<InstanceConfig>> =
        query_scalar("SELECT config FROM instances WHERE session = $1 LIMIT 1")
            .bind(session)
            .fetch_optional(&mut *transaction)
            .await
            .expect("Postgres is reachable");
    let mut config = config.clone();
    if let Some(network) = member
        .as_ref()
        .and_then(|member| member.capabilities.network())
    {
        config
            .capabilities
            .network_relay
            .get_or_insert_default()
            .network = Some(network.clone());
    }

    let instance = query_scalar(
        "WITH added AS (
             UPDATE sessions
             SET next_instance = next_instance + 1
             WHERE id = $1
             RETURNING next_instance - 1 AS id
         )
         INSERT INTO instances (session, id, kind, config)
         SELECT $1, added.id, $2, $3 FROM added
         RETURNING id",
    )
    .bind(session)
    .bind(InstanceKind::from_config(&config))
    .bind(Json(config))
    .fetch_one(&mut *transaction)
    .await
    .expect("Postgres is reachable");

    transaction.commit().await.expect("Postgres is reachable");

    Ok(instance)
}

#[cfg(test)]
mod tests {
    use std::num::{NonZeroU16, NonZeroU32};
    use std::path::PathBuf;

    use instance_config::{CapabilitiesConfig, InstanceConfig, VmConfig};
    use qemu::Resources;
    use sqlx::types::Json;
    use sqlx::{PgPool, query, query_as};

    use crate::database::leases::{self, InstanceKind, SessionError};
    use testing::TestDatabase;

    #[tokio::test]
    async fn adding_an_instance_inserts_it_into_a_new_session() {
        // Setup
        let test_database = TestDatabase::create().await;
        let pool = PgPool::connect_with(test_database.connect_options.clone())
            .await
            .unwrap();
        crate::database::create_tables(&pool).await;
        let session = leases::add_session(&pool).await;
        let config = InstanceConfig {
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
        };

        // Execution
        let instance = super::add_instance(&pool, session, &config).await.unwrap();

        // Checks
        let (kind, Json(stored_config)): (InstanceKind, Json<InstanceConfig>) =
            query_as("SELECT kind, config FROM instances WHERE session = $1 AND id = $2")
                .bind(session)
                .bind(instance)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!((instance, kind), (1, InstanceKind::Qemu));
        assert_eq!(stored_config.capabilities, config.capabilities);
    }

    #[tokio::test]
    async fn a_faulted_session_takes_no_instance() {
        // Setup
        let test_database = TestDatabase::create().await;
        let pool = PgPool::connect_with(test_database.connect_options.clone())
            .await
            .unwrap();
        crate::database::create_tables(&pool).await;
        let session = leases::add_session(&pool).await;
        query("UPDATE sessions SET fault = 'broken' WHERE id = $1")
            .bind(session)
            .execute(&pool)
            .await
            .unwrap();
        let config = InstanceConfig {
            vm: VmConfig::Qemu {
                image: PathBuf::from("/images/alpine"),
                resources: Resources {
                    cpus: NonZeroU16::MIN,
                    memory_mib: NonZeroU32::MIN,
                    disk_gib: NonZeroU32::MIN,
                },
                upload: None,
            },
            capabilities: CapabilitiesConfig::default(),
        };

        // Execution
        let added = super::add_instance(&pool, session, &config).await;

        // Checks
        assert_eq!(added, Err(SessionError::Faulted));
    }
}
