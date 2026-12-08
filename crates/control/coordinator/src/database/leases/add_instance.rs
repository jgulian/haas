use instance_config::InstanceConfig;
use sqlx::types::Json;
use sqlx::{PgPool, query_scalar};

use super::{InstanceKind, SessionError};

pub(crate) async fn add_instance(
    pool: &PgPool,
    session: i64,
    config: &InstanceConfig,
) -> Result<i64, SessionError> {
    let mut transaction = pool.begin().await.expect("Postgres is reachable");

    let frozen: Option<bool> = query_scalar("SELECT frozen FROM sessions WHERE id = $1 FOR UPDATE")
        .bind(session)
        .fetch_optional(&mut *transaction)
        .await
        .expect("Postgres is reachable");

    match frozen {
        None => return Err(SessionError::NotFound),
        Some(false) => return Err(SessionError::NotFrozen),
        Some(true) => {}
    }

    let instance = query_scalar(
        "INSERT INTO instances (session, kind, config)
         VALUES ($1, $2, $3)
         RETURNING id",
    )
    .bind(session)
    .bind(InstanceKind::from_config(config))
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
    use sqlx::{PgPool, query_as};

    use crate::database::leases::{self, InstanceKind};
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
                image: PathBuf::from("/images/alpine-qemu"),
                resources: Resources {
                    cpus: NonZeroU16::new(4).unwrap(),
                    memory_mib: NonZeroU32::new(4096).unwrap(),
                    disk_gib: NonZeroU32::MIN,
                },
            },
            capabilities: CapabilitiesConfig::default(),
        };

        // Execution
        let instance = super::add_instance(&pool, session, &config).await.unwrap();

        // Checks
        let (stored_session, kind, Json(stored_config)): (i64, InstanceKind, Json<InstanceConfig>) =
            query_as("SELECT session, kind, config FROM instances WHERE id = $1")
                .bind(instance)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!((stored_session, kind), (session, InstanceKind::Qemu));
        assert_eq!(stored_config.capabilities, config.capabilities);
    }
}
