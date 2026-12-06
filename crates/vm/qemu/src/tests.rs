use std::num::{NonZeroU16, NonZeroU32};
use std::{fs, time::SystemTime};

use tempfile::TempDir;

use super::QemuVm;
use super::qmp::QueryStatus;
use super::specification::{QemuSpecification, Resources};
use ::domain::Domain;

#[tokio::test]
#[cfg_attr(not(feature = "qemu"), ignore = "needs QEMU, run with --features qemu")]
async fn a_booted_vm_says_it_runs_over_qmp() {
    let (root, spec) = setup();
    let vm = QemuVm::create(spec, &root.path().join("vm")).await.unwrap();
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
    vm.shutdown(true).await.unwrap();

    assert_eq!(status.status, "running");
}

/// A small specification of the reference Alpine image.
fn qemu_specification() -> QemuSpecification {
    let resources = Resources {
        cpus: NonZeroU16::MIN,
        memory_mib: NonZeroU32::new(256).unwrap(),
        disk_gib: NonZeroU32::MIN,
    };

    QemuSpecification::new(testing::alpine_qemu(), resources)
}

/// A scratch directory holding an empty VM directory, and a small specification of the reference
/// Alpine image.
fn setup() -> (TempDir, QemuSpecification) {
    let scratch = testing::scratch();
    fs::create_dir(scratch.path().join("vm")).unwrap();

    (scratch, qemu_specification())
}
