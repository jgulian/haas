use std::num::{NonZeroU16, NonZeroU32};
use std::{fs, time::SystemTime};

use tempfile::TempDir;

use super::QemuVm;
use super::qmp::QueryStatus;
use super::specification::{QemuSpecification, Resources};
use ::domain::Domain;
use ::domain::capabilities::list::Capabilities;
use ::domain::shell::{GuestCommand, GuestShell};

domain_tests::define_domain_tests!(
    #[cfg_attr(not(feature = "qemu"), ignore = "needs QEMU, run with --features qemu")]
    crate::QemuVm,
    crate::tests::qemu_specification()
);

#[tokio::test]
#[cfg_attr(not(feature = "qemu"), ignore = "needs QEMU, run with --features qemu")]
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
#[cfg_attr(not(feature = "qemu"), ignore = "needs QEMU, run with --features qemu")]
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

/// A small specification of the reference Alpine image, with an empty workspace.
fn qemu_specification() -> QemuSpecification {
    let resources = Resources {
        cpus: NonZeroU16::MIN,
        memory_mib: NonZeroU32::new(256).unwrap(),
        disk_gib: NonZeroU32::MIN,
    };

    QemuSpecification::new(testing::alpine_qemu(), None, resources)
}

/// A scratch directory holding an empty VM directory, and a small specification of the reference
/// Alpine image.
fn setup() -> (TempDir, QemuSpecification) {
    let scratch = testing::scratch();
    fs::create_dir(scratch.path().join("vm")).unwrap();

    (scratch, qemu_specification())
}
