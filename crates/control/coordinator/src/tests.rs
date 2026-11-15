use std::num::{NonZeroU16, NonZeroU32};

use sqlx::PgPool;

use super::Coordinator;
use sessions::leases;
use sessions::leases::{
    InstanceConfig, LeaseTarget, ModelRequestHandler, SessionMetadata, WorkspaceId,
};
use sessions::workers::WorkerKind;
use testing::TestDatabase;

#[tokio::test]
async fn a_registered_worker_takes_the_lease_of_a_free_workspace() {
    // Setup
    let test_database = TestDatabase::create().await;
    let (certificate, key) = testing::tunnel_certificate();
    let pool = PgPool::connect_with(test_database.connect_options.clone())
        .await
        .unwrap();
    let coordinator = Coordinator::connect(pool, None, &certificate, &key).await;
    let session = leases::add_session(
        &coordinator.pool,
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
        &coordinator.pool,
        session,
        &InstanceConfig::Workspace {
            memory_gbs: NonZeroU16::new(4).unwrap(),
            cpus: NonZeroU16::new(4).unwrap(),
            disk_gbs: NonZeroU32::MIN,
        },
    )
    .await
    .unwrap();

    // Execution
    let worker = coordinator
        .register(WorkerKind::Workspace {
            memory_gbs: 4,
            cpus: 4,
        })
        .await;
    let lease = worker.next().await;

    // Checks
    assert_eq!(
        lease.target(),
        LeaseTarget::Workspace(WorkspaceId(instance as u64))
    );
}
