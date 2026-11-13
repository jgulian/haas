use std::num::{NonZeroU16, NonZeroU32};

use rmpv::Value;

use super::{controller::Controller, tunnel::tests::tunnel_certificate};
use crate::{
    coordinator::{Coordinator, registry::WorkerKind},
    storage::database::{
        Database,
        leases::{InstanceConfig, ModelRequestHandler, SessionMetadata},
    },
    testing::TestDatabase,
    util::checkpoint_queue::Sent,
};

#[tokio::test]
async fn a_workspace_and_its_agent_send_to_each_other_through_a_tunnel() {
    // Setup
    let test_database = TestDatabase::create().await;
    let database = Database::connect(test_database.connect_options.clone()).await;
    let session = database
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
    database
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
    database
        .add_instance(session, &InstanceConfig::Agent)
        .await
        .unwrap();
    let (certificate, key) = tunnel_certificate();
    let workspace_coordinator = Coordinator::connect(
        test_database.connect_options.clone(),
        None,
        &certificate,
        &key,
    )
    .await;
    let harness_coordinator = Coordinator::connect(
        test_database.connect_options.clone(),
        None,
        &certificate,
        &key,
    )
    .await;
    let workspace_worker = workspace_coordinator
        .register(WorkerKind::Workspace {
            memory_gbs: 4,
            cpus: 4,
        })
        .await;
    let harness_worker = harness_coordinator
        .register(WorkerKind::Harness { slots: 1 })
        .await;
    let workspace_lease = workspace_worker.next().await;
    let harness_lease = harness_worker.next().await;
    let mut workspace_controller = Controller::new(&workspace_lease);
    let mut harness_controller = Controller::new(&harness_lease);

    // Execution
    let ((mut to_harness, mut from_harness), (mut to_workspace, mut from_workspace)) = tokio::join!(
        workspace_controller.tunnel("tools"),
        harness_controller.tunnel("tools"),
    );

    to_harness.send(Value::from("from the workspace"));
    to_workspace.send(Value::from("from the harness"));
    let both_heard = async { tokio::join!(from_workspace.receive(), from_harness.receive()) };
    let (heard_by_harness, heard_by_workspace) = tokio::select! {
        heard = both_heard => heard,
        () = workspace_controller.run() => panic!("The harness holds its tunnel open"),
        () = harness_controller.run() => panic!("The workspace holds its tunnel open"),
    };

    // Checks
    assert_eq!(
        heard_by_harness,
        Some(Sent::Message(Value::from("from the workspace")))
    );
    assert_eq!(
        heard_by_workspace,
        Some(Sent::Message(Value::from("from the harness")))
    );
}
