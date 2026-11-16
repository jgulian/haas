use sqlx::{PgPool, query_as};

use super::LeaseState;
use crate::checkpoints::CheckpointEvent;

pub async fn lease_state(pool: &PgPool, instance: i64) -> LeaseState {
    let (fence, session, checkpoint, file_store_base_location, frozen): (
        i64,
        i64,
        Option<i64>,
        Option<String>,
        bool,
    ) = query_as(
        "SELECT
             instance.fence,
             session.id,
             checkpoint.id,
             checkpoint.file_store_base_location,
             session.frozen
         FROM instances AS instance
         JOIN sessions AS session ON session.id = instance.session
         LEFT JOIN checkpoints AS checkpoint
             ON checkpoint.session = session.id AND checkpoint.status = 'taking'
         WHERE instance.id = $1",
    )
    .bind(instance)
    .fetch_one(pool)
    .await
    .expect("Postgres is reachable");
    let taking_checkpoint =
        checkpoint
            .zip(file_store_base_location)
            .map(
                |(checkpoint, file_store_base_location)| CheckpointEvent::Requested {
                    session,
                    checkpoint,
                    frozen,
                    file_store_base_location,
                },
            );

    LeaseState {
        fence,
        taking_checkpoint,
        frozen,
    }
}

#[cfg(test)]
mod tests {
    use std::num::{NonZeroU16, NonZeroU32};

    use sqlx::{PgPool, query_scalar};

    use crate::checkpoints::CheckpointEvent;
    use crate::leases;
    use crate::leases::{InstanceConfig, ModelRequestHandler, SessionMetadata};
    use testing::TestDatabase;

    #[tokio::test]
    async fn an_instances_lease_state_has_its_sessions_taking_checkpoint() {
        // Setup
        let test_database = TestDatabase::create().await;
        let pool = PgPool::connect_with(test_database.connect_options.clone())
            .await
            .unwrap();
        crate::database::create_tables(&pool).await;
        let session = leases::add_session(
            &pool,
            &SessionMetadata {
                harness_model: "open-test-model".into(),
                reasoning_effort: None,
                context_window: 272000,
                tools: Vec::new(),
                model_request_handler: ModelRequestHandler::Remote {
                    url: "http://localhost/v1/responses".into(),
                    credentials: "test".into(),
                },
            },
        )
        .await;
        let instance = leases::add_instance(
            &pool,
            session,
            &InstanceConfig::Workspace {
                memory_gbs: NonZeroU16::new(4).unwrap(),
                cpus: NonZeroU16::new(4).unwrap(),
                disk_gbs: NonZeroU32::MIN,
            },
        )
        .await
        .unwrap();
        let checkpoint: i64 = query_scalar("SELECT id FROM checkpoints WHERE session = $1")
            .bind(session)
            .fetch_one(&pool)
            .await
            .unwrap();

        // Execution
        let lease_state = super::lease_state(&pool, instance).await;

        // Checks
        let taking_checkpoint = CheckpointEvent::Requested {
            session,
            checkpoint,
            frozen: false,
            file_store_base_location: format!("{session}/checkpoint/{checkpoint}"),
        };
        assert_eq!(
            (
                lease_state.fence,
                lease_state.taking_checkpoint,
                lease_state.frozen
            ),
            (0, Some(taking_checkpoint), false)
        );
    }
}
