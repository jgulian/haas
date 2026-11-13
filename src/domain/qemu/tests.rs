use std::{fs, time::SystemTime};

use tempfile::TempDir;

use super::{
    super::{
        Capabilities, Domain,
        shell::{GuestCommand, GuestShell},
        tests::qemu_specification,
    },
    QemuVm,
    qmp::QueryStatus,
    specification::QemuSpecification,
};
use crate::testing;

#[tokio::test]
async fn a_booted_vm_says_it_runs_over_qmp() {
    let (root, spec) = setup();
    let vm = QemuVm::create(spec, Capabilities::new(), &root.path().join("vm"))
        .await
        .unwrap();
    vm.boot(SystemTime::now()).await.unwrap();

    let status = vm
        .state
        .lock()
        .await
        .running()
        .qmp
        .execute(QueryStatus {})
        .await
        .unwrap();
    vm.kill().await;

    assert_eq!(status.status, "running");
}

#[tokio::test]
async fn a_booted_guest_reads_its_workspace() {
    let (root, mut spec) = setup();
    spec.archive = Some(testing::archive(root.path(), &[("notes.txt", "hi")]));

    let vm = QemuVm::create(spec, Capabilities::new(), &root.path().join("vm"))
        .await
        .unwrap();
    vm.boot(SystemTime::now()).await.unwrap();
    let notes = GuestCommand::new(&["cat", "/workspace/notes.txt"]);
    let notes = vm
        .state
        .lock()
        .await
        .running()
        .shell
        .lock()
        .await
        .run(&notes)
        .await
        .unwrap();
    let owner = GuestCommand::new(&["stat", "-c", "%u:%g", "/workspace/notes.txt"]);
    let owner = vm
        .state
        .lock()
        .await
        .running()
        .shell
        .lock()
        .await
        .run(&owner)
        .await
        .unwrap();
    vm.kill().await;

    assert_eq!((notes.output.as_str(), notes.exit_code), ("hi", 0));
    assert_eq!((owner.output.as_str(), owner.exit_code), ("1001:1001\n", 0));
}

/// A scratch directory holding an empty VM directory, and a small specification of the reference
/// Alpine image.
fn setup() -> (TempDir, QemuSpecification) {
    let scratch = testing::scratch();
    fs::create_dir(scratch.path().join("vm")).unwrap();

    (scratch, qemu_specification())
}
