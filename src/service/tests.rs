use super::{
    controller::Controller,
    tunnel::{TunnelTarget, tests::tunnel_certificate},
};
use crate::{
    coordinator::{Coordinator, registry::WorkerKind},
    storage::database::{Database, leases::InstanceKind},
    testing::TestDatabase,
};

#[tokio::test]
async fn a_workspace_and_its_agent_send_and_call_each_other_through_a_tunnel() {
    // Setup
    let test_database = TestDatabase::create().await;
    let database = Database::connect(test_database.connect_options.clone()).await;
    let workspace = database
        .add_instance(None, InstanceKind::Workspace, 4, 4)
        .await
        .unwrap();
    database
        .add_instance(Some(workspace.session), InstanceKind::Agent, 1, 1)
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
    let workspace_controller = Controller::new(workspace_worker.next().await);
    let harness_controller = Controller::new(harness_worker.next().await);

    // Execution
    let (workspace_tunnel, harness_tunnel) = tokio::join!(
        workspace_controller.tunnel(TunnelTarget::Harness, "tools"),
        harness_controller.tunnel(TunnelTarget::Workspace, "tools"),
    );

    workspace_tunnel
        .send("from the workspace".to_string())
        .await;
    harness_tunnel.send("from the harness".to_string()).await;
    let heard_by_harness: String = harness_tunnel.receive().await;
    let heard_by_workspace: String = workspace_tunnel.receive().await;

    let (harness_answer, ()) = tokio::join!(
        workspace_tunnel.remote::<String, String>("ask the harness".to_string()),
        harness_tunnel.answer(|request: String| format!("the harness heard: {request}")),
    );
    let (workspace_answer, ()) = tokio::join!(
        harness_tunnel.remote::<String, String>("ask the workspace".to_string()),
        workspace_tunnel.answer(|request: String| format!("the workspace heard: {request}")),
    );

    // Checks
    assert_eq!(heard_by_harness, "from the workspace");
    assert_eq!(heard_by_workspace, "from the harness");
    assert_eq!(harness_answer, "the harness heard: ask the harness");
    assert_eq!(workspace_answer, "the workspace heard: ask the workspace");
}
