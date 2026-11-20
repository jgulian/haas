use std::collections::HashMap;
use std::num::{NonZeroU16, NonZeroU32};

use rmpv::Value;
use sqlx::PgPool;

use super::Controller;
use coordinator::Coordinator;
use file_store::local::LocalFileStore;
use sessions::config::{HarnessConfig, InstanceConfig, ModelRequestHandler, WorkspaceConfig};
use sessions::leases;
use sessions::workers::WorkerKind;
use testing::TestDatabase;

#[tokio::test]
async fn a_message_sent_before_a_checkpoint_comes_first_through_the_tunnel_after_a_restore() {
    // Setup
    let test_database = TestDatabase::create().await;
    let (certificate, key) = testing::tunnel_certificate();
    let pool = PgPool::connect_with(test_database.connect_options.clone())
        .await
        .unwrap();
    let harnesses = Coordinator::connect(pool.clone(), None, &certificate, &key).await;
    let workspaces = Coordinator::connect(pool.clone(), None, &certificate, &key).await;
    let scratch = testing::scratch();
    let file_store = LocalFileStore::open(scratch.path().join("file-store"));
    let session = leases::add_session(&pool).await;
    let workspace = InstanceConfig::Workspace(WorkspaceConfig {
        memory_gbs: NonZeroU16::new(4).unwrap(),
        cpus: NonZeroU16::new(4).unwrap(),
        disk_gbs: NonZeroU32::MIN,
        workspace_path: None,
    });
    let agent = InstanceConfig::Agent(HarnessConfig {
        model: "open-test-model".into(),
        reasoning_effort: None,
        context_window: 272000,
        mcp_servers: HashMap::new(),
        model_request_handler: ModelRequestHandler::Remote {
            url: "http://localhost/v1/responses".into(),
            credentials: "test".into(),
        },
    });
    leases::add_instance(&pool, session, &workspace).await;
    leases::add_instance(&pool, session, &agent).await;
    let harness_worker = harnesses.register(WorkerKind::Harness { slots: 1 }).await;
    let harness_lease = harness_worker.next().await;
    let workspace_worker = workspaces
        .register(WorkerKind::Workspace {
            memory_gbs: 4,
            cpus: 4,
        })
        .await;
    let workspace_lease = workspace_worker.next().await;
    let mut harness = Controller::new(&harness_lease, &file_store);
    let mut workspace = Controller::new(&workspace_lease, &file_store);
    let (mut to_workspace, from_workspace) = harness.tunnel("exec").await;
    let (to_harness, mut from_harness) = workspace.tunnel("exec").await;

    // Thing: the harness sends a message, and the workspace hasn't received it when both save.
    to_workspace.send(Value::from("before"));
    tokio::join!(harness.checkpoint(), workspace.checkpoint());

    // Other thing: the harness sends another message and the workspace takes the next one.
    to_workspace.send(Value::from("after"));
    let received = tokio::select! {
        () = harness.run() => unreachable!("The tunnel stays open"),
        () = workspace.run() => unreachable!("The tunnel stays open"),
        received = from_harness.receive() => received,
    };
    drop((harness, to_workspace, from_workspace));
    drop((workspace, to_harness, from_harness));

    // Other thing again: the same over the tunnel a restored harness and workspace open.
    let mut harness = Controller::new(&harness_lease, &file_store);
    let mut workspace = Controller::new(&workspace_lease, &file_store);
    let (mut to_workspace, _from_workspace) = harness.tunnel("exec").await;
    let (_to_harness, mut from_harness) = workspace.tunnel("exec").await;
    to_workspace.send(Value::from("after"));
    let received_again = tokio::select! {
        () = harness.run() => unreachable!("The tunnel stays open"),
        () = workspace.run() => unreachable!("The tunnel stays open"),
        received = from_harness.receive() => received,
    };

    // Checks
    assert_eq!(received, Some(Value::from("before")));
    assert_eq!(received_again, received);
}
