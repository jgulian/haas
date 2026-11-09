use std::{
    fs,
    num::{NonZeroU16, NonZeroU32},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use tempfile::TempDir;

use super::{
    super::{
        Capabilities, Domain,
        capabilities::GuestTools,
        shell::{GuestCommand, GuestShell},
    },
    QemuVm,
    qmp::QueryStatus,
    specification::{QemuSpecification, Resources},
};
use crate::testing;

#[tokio::test]
async fn a_booted_vm_says_it_runs_over_qmp() {
    let (root, spec) = setup();
    let mut vm = QemuVm::create(spec, Capabilities::new(), &root.path().join("vm"))
        .await
        .unwrap();
    vm.boot(SystemTime::now()).await.unwrap();

    let status = vm
        .state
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

    let mut vm = QemuVm::create(spec, Capabilities::new(), &root.path().join("vm"))
        .await
        .unwrap();
    vm.boot(SystemTime::now()).await.unwrap();
    let notes = GuestCommand::new(&["cat", "/workspace/notes.txt"]);
    let notes = vm
        .state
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

#[tokio::test]
#[ignore = "QEMU restore is unimplemented for now"]
async fn a_command_running_at_a_checkpoint_gives_its_output_after_a_restore() {
    let (root, spec) = setup();
    let mut vm = QemuVm::create(spec, Capabilities::new(), &root.path().join("vm"))
        .await
        .unwrap();
    vm.boot(SystemTime::now()).await.unwrap();
    let guest_tools = vm.get_capability::<GuestTools>().unwrap();
    let reads = ["sh", "-c", r#"read line && echo "got $line""#];
    let reader = guest_tools.shell(&reads).await.unwrap().unwrap();
    let save = vm.checkpoint().await.unwrap();
    vm.kill().await;

    let (_, spec) = setup();
    let mut vm = QemuVm::restore(spec, Capabilities::new(), &save, &root.path().join("vm"))
        .await
        .unwrap();
    vm.resume(SystemTime::now()).await.unwrap();
    let guest_tools = vm.get_capability::<GuestTools>().unwrap();
    let mut input: &[u8] = b"hi\n";
    let mut echoed = Vec::new();
    loop {
        let io = guest_tools.io(reader, input).await.unwrap().unwrap();
        input = b"";
        echoed.extend(io.output);
        if io.exit.is_some() {
            break;
        }
    }
    let next = guest_tools.shell(&["true"]).await.unwrap().unwrap();
    vm.kill().await;

    assert_eq!(echoed, b"got hi\n");
    assert_eq!(next, reader + 1);
}

#[tokio::test]
async fn a_checkpoint_pauses_the_vm_until_it_resumes() {
    let (root, spec) = setup();
    let mut vm = QemuVm::create(spec, Capabilities::new(), &root.path().join("vm"))
        .await
        .unwrap();
    vm.boot(SystemTime::now()).await.unwrap();

    let first = vm.checkpoint().await.unwrap();
    let paused = vm
        .state
        .running()
        .qmp
        .execute(QueryStatus {})
        .await
        .unwrap();
    vm.resume(SystemTime::now()).await.unwrap();
    let write = GuestCommand::new(&["sh", "-c", "echo hi > /workspace/notes.txt && sync"]);
    let wrote = vm
        .state
        .running()
        .shell
        .lock()
        .await
        .run(&write)
        .await
        .unwrap();
    let second = vm.checkpoint().await.unwrap();
    let at = UNIX_EPOCH + Duration::from_secs(2_000_000_000);
    vm.resume(at).await.unwrap();
    let clock = vm
        .state
        .running()
        .shell
        .lock()
        .await
        .run(&GuestCommand::new(&["date", "+%s"]))
        .await
        .unwrap();
    let running = vm
        .state
        .running()
        .qmp
        .execute(QueryStatus {})
        .await
        .unwrap();
    vm.kill().await;

    assert_eq!(paused.status, "postmigrate");
    assert_eq!(running.status, "running");
    assert_eq!(wrote.exit_code, 0);
    for file in first.files().chain(second.files()) {
        assert!(
            root.path().join("vm").join(file).exists(),
            "{file} is saved"
        );
    }
    let clock: u64 = clock.output.trim().parse().unwrap();
    assert!(
        (2_000_000_000..2_000_000_005).contains(&clock),
        "The guest's clock is set: {clock}"
    );
}

#[tokio::test]
#[ignore = "QEMU restore is unimplemented for now"]
async fn a_restored_guest_finds_its_files_where_it_left_them() {
    let (root, spec) = setup();
    let mut vm = QemuVm::create(spec, Capabilities::new(), &root.path().join("vm"))
        .await
        .unwrap();
    vm.boot(SystemTime::now()).await.unwrap();
    // The second save backs up only what changed since the first.
    vm.checkpoint().await.unwrap();
    vm.resume(SystemTime::now()).await.unwrap();
    let write = "echo disk > /workspace/disk.txt && sync && echo memory > /workspace/memory.txt";
    vm.state
        .running()
        .shell
        .lock()
        .await
        .run(&GuestCommand::new(&["sh", "-c", write]))
        .await
        .unwrap();
    let save = vm.checkpoint().await.unwrap();
    vm.kill().await;

    let (_, spec) = setup();
    let mut vm = QemuVm::restore(spec, Capabilities::new(), &save, &root.path().join("vm"))
        .await
        .unwrap();
    vm.resume(SystemTime::now()).await.unwrap();
    // Dropping the clean pages reads disk.txt from the restored disk. memory.txt was never
    // written out, so only the restored RAM has it.
    let read = "echo 3 > /proc/sys/vm/drop_caches && cat /workspace/disk.txt /workspace/memory.txt";
    let read = vm
        .state
        .running()
        .shell
        .lock()
        .await
        .run(&GuestCommand::new(&["sh", "-c", read]))
        .await
        .unwrap();
    vm.kill().await;

    assert_eq!(
        (read.output.as_str(), read.exit_code),
        ("disk\nmemory\n", 0)
    );
}

/// A scratch directory holding an empty VM directory, and a small specification of the reference
/// Alpine image.
fn setup() -> (TempDir, QemuSpecification) {
    let scratch = testing::scratch();
    fs::create_dir(scratch.path().join("vm")).unwrap();
    let spec = QemuSpecification::new(
        testing::alpine_ubuntu(),
        None,
        Resources {
            cpus: NonZeroU16::MIN,
            memory_mib: NonZeroU32::new(256).unwrap(),
            disk_gib: NonZeroU32::MIN,
        },
    );

    (scratch, spec)
}
