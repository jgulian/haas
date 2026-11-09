use super::{
    Coordinator,
    leasing::{LeaseTarget, WorkspaceId},
    registry::WorkerKind,
};
use crate::{
    service::tunnel::tests::tunnel_certificate, storage::database::leases::InstanceKind,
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
    let added = coordinator
        .database
        .add_instance(None, InstanceKind::Workspace, 4, 4)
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
        LeaseTarget::Workspace(WorkspaceId(added.instance as u64))
    );
}
