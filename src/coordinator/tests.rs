use std::num::{NonZeroU16, NonZeroU32};

use super::{
    Coordinator,
    leasing::{LeaseTarget, WorkspaceId},
    registry::WorkerKind,
};
use crate::{
    service::tunnel::tests::tunnel_certificate,
    storage::database::leases::{InstanceConfig, ModelRequestHandler, SessionMetadata},
    testing::TestDatabase,
};

#[tokio::test]
async fn a_registered_worker_takes_the_lease_of_a_free_workspace() {
    // Setup
    let test_database = TestDatabase::create().await;
    let (certificate, key) = tunnel_certificate();
    let coordinator = Coordinator::connect(
        test_database.connect_options.clone(),
        None,
        &certificate,
        &key,
    )
    .await;
    let session = coordinator
        .database
        .add_session(&SessionMetadata {
            harness_model: "open-test-model".into(),
            reasoning_effort: None,
            context_window: 272000,
            tools: Vec::new(),
            model_request_handler: ModelRequestHandler::Remote {
                url: "http://localhost/v1/responses".into(),
                credentials: "test".into(),
            },
        })
        .await;
    let instance = coordinator
        .database
        .add_instance(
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
