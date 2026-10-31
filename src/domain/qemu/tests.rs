use std::{
    fs,
    num::{NonZeroU16, NonZeroU32},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use serde_json::{Value, json};
use tempfile::TempDir;

use super::{
    super::{Domain, channel::ChannelName},
    QemuVm,
    files::VmFiles,
    image::Image,
    qmp::QueryStatus,
    shell::GuestCommand,
    spec::{QemuSpec, Resources},
};
use crate::testing;

#[tokio::test]
async fn a_booted_vm_says_it_runs_over_qmp() {
    let (_root, image, files, spec) = setup().await;
    let vm = QemuVm::boot(&spec, &image, None, files, SystemTime::now())
        .await
        .unwrap();

    let status = vm.qmp.execute(QueryStatus {}).await.unwrap();
    vm.kill().await;

    assert_eq!(status.status, "running");
}

#[tokio::test]
async fn a_booted_guest_reads_its_workspace() {
    let (root, image, files, spec) = setup().await;
    let archive = testing::archive(root.path(), &[("notes.txt", "hi")]);

    let mut vm = QemuVm::boot(&spec, &image, Some(&archive), files, SystemTime::now())
        .await
        .unwrap();
    let notes = GuestCommand::new(&["cat", "/workspace/notes.txt"]);
    let notes = vm.shell.run(&notes).await.unwrap();
    let owner = GuestCommand::new(&["stat", "-c", "%u:%g", "/workspace/notes.txt"]);
    let owner = vm.shell.run(&owner).await.unwrap();
    vm.kill().await;

    assert_eq!((notes.output.as_str(), notes.exit_code), ("hi", 0));
    assert_eq!((owner.output.as_str(), owner.exit_code), ("1001:1001\n", 0));
}

#[tokio::test]
async fn commands_running_at_a_checkpoint_give_their_output_after_a_restore() {
    let (root, image, files, spec) = setup().await;
    let mut vm = QemuVm::boot(&spec, &image, None, files, SystemTime::now())
        .await
        .unwrap();
    let mut ids = Vec::new();
    for n in 1..=3 {
        let echo = format!("sleep 5 && echo {n}");
        let id = vm.guest_tools.shell(&["sh", "-c", &echo]).await.unwrap();
        ids.push(id.unwrap());
    }
    let save = vm.checkpoint().await.unwrap();
    vm.kill().await;

    let files = VmFiles::open(root.path().join("vm"), 2);
    let mut vm = QemuVm::restore(&save, files).await.unwrap();
    vm.resume(SystemTime::now()).await.unwrap();
    let mut outputs = Vec::new();
    for &id in &ids {
        let mut output = Vec::new();
        loop {
            let io = vm.guest_tools.io(id, b"").await.unwrap().unwrap();
            output.extend(io.output);
            if io.exit.is_some() {
                break;
            }
        }
        outputs.push(output);
    }
    let reads = ["sh", "-c", r#"read line && echo "got $line""#];
    let reader = vm.guest_tools.shell(&reads).await.unwrap().unwrap();
    let mut input: &[u8] = b"hi\n";
    let mut echoed = Vec::new();
    loop {
        let io = vm.guest_tools.io(reader, input).await.unwrap().unwrap();
        input = b"";
        echoed.extend(io.output);
        if io.exit.is_some() {
            break;
        }
    }
    vm.kill().await;

    assert_eq!(outputs, [b"1\n", b"2\n", b"3\n"]);
    assert_eq!(reader, ids.last().unwrap() + 1);
    assert_eq!(echoed, b"got hi\n");
}

#[tokio::test]
async fn a_guest_program_and_the_host_send_each_other_a_message() {
    let (root, image, files, mut spec) = setup().await;
    let echo = ChannelName("echo".into());
    spec.add(Vec::new(), vec![echo.clone()]);
    let channel = include_str!("../channel/channel.py");
    let archive = testing::archive(root.path(), &[("channel.py", channel), ("echo.py", ECHO)]);

    let mut vm = QemuVm::boot(&spec, &image, Some(&archive), files, SystemTime::now())
        .await
        .unwrap();
    let mut channel = vm.channel(echo);
    channel.send(&"hi");
    let start = GuestCommand::new(&["sh", "-c", "python3 /workspace/echo.py >/dev/ttyS0 2>&1 &"]);
    let started = vm.shell.run(&start).await.unwrap();
    let echoed: Value = channel.receive().await.unwrap();
    vm.kill().await;

    assert_eq!(started.exit_code, 0);
    assert_eq!(echoed, json!({"echo": "hi"}));
}

#[tokio::test]
async fn a_checkpoint_pauses_the_vm_until_it_resumes() {
    let (root, image, files, spec) = setup().await;
    let mut vm = QemuVm::boot(&spec, &image, None, files, SystemTime::now())
        .await
        .unwrap();

    let first = vm.checkpoint().await.unwrap();
    let paused = vm.qmp.execute(QueryStatus {}).await.unwrap();
    vm.resume(SystemTime::now()).await.unwrap();
    let write = GuestCommand::new(&["sh", "-c", "echo hi > /workspace/notes.txt && sync"]);
    let wrote = vm.shell.run(&write).await.unwrap();
    let second = vm.checkpoint().await.unwrap();
    let at = UNIX_EPOCH + Duration::from_secs(2_000_000_000);
    vm.resume(at).await.unwrap();
    let clock = vm
        .shell
        .run(&GuestCommand::new(&["date", "+%s"]))
        .await
        .unwrap();
    let running = vm.qmp.execute(QueryStatus {}).await.unwrap();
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
async fn a_restored_guest_finds_its_files_where_it_left_them() {
    let (root, image, files, spec) = setup().await;
    let mut vm = QemuVm::boot(&spec, &image, None, files, SystemTime::now())
        .await
        .unwrap();
    // The second save backs up only what changed since the first.
    vm.checkpoint().await.unwrap();
    vm.resume(SystemTime::now()).await.unwrap();
    let write = "echo disk > /workspace/disk.txt && sync && echo memory > /workspace/memory.txt";
    vm.shell
        .run(&GuestCommand::new(&["sh", "-c", write]))
        .await
        .unwrap();
    let save = vm.checkpoint().await.unwrap();
    vm.kill().await;

    let files = VmFiles::open(root.path().join("vm"), 2);
    let mut vm = QemuVm::restore(&save, files).await.unwrap();
    vm.resume(SystemTime::now()).await.unwrap();
    // Dropping the clean pages reads disk.txt from the restored disk. memory.txt was never
    // written out, so only the restored RAM has it.
    let read = "echo 3 > /proc/sys/vm/drop_caches && cat /workspace/disk.txt /workspace/memory.txt";
    let read = vm
        .shell
        .run(&GuestCommand::new(&["sh", "-c", read]))
        .await
        .unwrap();
    vm.kill().await;

    assert_eq!(
        (read.output.as_str(), read.exit_code),
        ("disk\nmemory\n", 0)
    );
}

/// Sends the host's first message back. It then stays connected, since the host drops a message
/// whose sender closes before the host takes it.
const ECHO: &str = r#"import sys

sys.path.insert(0, "/workspace")
from channel import Channel

channel = Channel.connect("echo")
channel.send({"echo": channel.receive()})
channel.receive()
"#;

/// A scratch directory holding an empty VM directory, the reference Alpine image, and a small
/// spec.
async fn setup() -> (TempDir, Image, VmFiles, QemuSpec) {
    let scratch = testing::scratch();
    let vm = scratch.path().join("vm");
    fs::create_dir(&vm).unwrap();
    let image = Image::open(&testing::alpine()).await.unwrap();
    let spec = QemuSpec::new(Resources {
        cpus: NonZeroU16::MIN,
        memory_mib: NonZeroU32::new(256).unwrap(),
        disk_gib: NonZeroU32::MIN,
    });

    (scratch, image, VmFiles::open(vm, 1), spec)
}
