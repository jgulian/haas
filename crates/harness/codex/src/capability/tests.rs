use std::{
    fs,
    num::{NonZeroU16, NonZeroU32},
    path::Path,
    time::SystemTime,
};

use base64::{Engine, prelude::BASE64_STANDARD};
use rstest::{fixture, rstest};
use serde_json::json;
use tempfile::TempDir;

use super::ExecServerProgram;
use domain::capabilities::list::Capabilities;
use domain::{Domain, DomainControl};
use firecracker::{FirecrackerSpecification, FirecrackerVm};
use guest_tools::GuestTools;
use qemu::{QemuSpecification, QemuVm, Resources};

#[fixture]
async fn exec_server_vm() -> (TempDir, QemuVm) {
    let scratch = testing::scratch();
    let directory = scratch.path().join("vm");
    fs::create_dir(&directory).unwrap();
    let resources = Resources {
        cpus: NonZeroU16::MIN,
        memory_mib: NonZeroU32::new(256).unwrap(),
        disk_gib: NonZeroU32::MIN,
    };
    let specification = QemuSpecification::new(testing::alpine_qemu(), resources);
    let mut capabilities = Capabilities::new();
    capabilities.add(ExecServerProgram::default());
    let mut vm = QemuVm::create(specification, capabilities, &directory)
        .await
        .unwrap();
    vm.control()
        .drive()
        .unwrap()
        .write(Path::new("/root/notes.txt"), b"hi")
        .unwrap();
    vm.boot(SystemTime::now()).await.unwrap();
    let exec_server = vm.get_capability::<ExecServerProgram>().unwrap();

    // Request: the host opens a session.
    exec_server
        .send(json!({"id": 0, "method": "initialize", "params": {"clientName": "haas"}}))
        .await;

    // Response: the exec server's session.
    let initialized = exec_server.receive().await.unwrap();
    assert!(
        initialized["result"]["sessionId"].is_string(),
        "The exec server opens a session: {initialized}"
    );

    // Request: the host is ready for the session.
    exec_server.send(json!({"method": "initialized"})).await;

    (scratch, vm)
}

/// `instructions.md` is Codex's default prompt as of 0.166.0
/// (`codex-rs/models-manager/prompt.md` at tag `rust-v0.166.0`), with its mentions of
/// `apply_patch` removed, since the model catalog turns that tool off. Before bumping Codex in the
/// image, check that `instructions.md` is still the prompt at the new tag, and remove any mentions
/// of `apply_patch` from it.
#[tokio::test]
#[cfg_attr(
    not(feature = "firecracker"),
    ignore = "needs Firecracker, run with --features firecracker"
)]
async fn the_harness_image_runs_codex_0_166() {
    let scratch = testing::scratch();
    let specification = FirecrackerSpecification::new(testing::alpine_firecracker());
    let mut capabilities = Capabilities::new();
    capabilities.add(GuestTools::default());
    let vm = FirecrackerVm::create(specification, capabilities, scratch.path())
        .await
        .unwrap();
    vm.boot(SystemTime::now()).await.unwrap();

    let guest_tools = vm.get_capability::<GuestTools>().unwrap();
    let version = guest_tools
        .shell(&[
            "sh",
            "-c",
            "/usr/local/bin/codex-app-server --version 2>/dev/null",
        ])
        .await
        .unwrap()
        .unwrap();
    let mut printed = Vec::new();
    let exit = loop {
        let io = guest_tools.io(version, b"").await.unwrap().unwrap();
        printed.extend(io.output);
        if let Some(exit) = io.exit {
            break exit;
        }
    };

    vm.kill().await;
    assert_eq!(
        (String::from_utf8(printed).unwrap(), exit),
        ("codex-app-server 0.166.0\n".into(), 0)
    );
}

#[rstest]
#[tokio::test]
#[cfg_attr(not(feature = "qemu"), ignore = "needs QEMU, run with --features qemu")]
async fn the_exec_server_reads_a_file_in_the_guest(
    #[future(awt)] exec_server_vm: (TempDir, QemuVm),
) {
    let (_scratch, vm) = exec_server_vm;
    let exec_server = vm.get_capability::<ExecServerProgram>().unwrap();

    // Request: the host reads the notes.
    exec_server
        .send(json!({
            "id": 1,
            "method": "fs/readFile",
            "params": {"path": "file:///root/notes.txt"},
        }))
        .await;

    // Response: the notes, in base64.
    let read = exec_server.receive().await.unwrap();

    vm.kill().await;
    assert_eq!(read, json!({"id": 1, "result": {"dataBase64": "aGk="}}));
}

#[rstest]
#[tokio::test]
#[cfg_attr(not(feature = "qemu"), ignore = "needs QEMU, run with --features qemu")]
async fn the_exec_server_runs_a_process_in_the_guest(
    #[future(awt)] exec_server_vm: (TempDir, QemuVm),
) {
    let (_scratch, vm) = exec_server_vm;
    let exec_server = vm.get_capability::<ExecServerProgram>().unwrap();

    // Request: the host starts `echo hi`.
    exec_server
        .send(json!({
            "id": 1,
            "method": "process/start",
            "params": {
                "processId": "echo",
                "argv": ["/bin/echo", "hi"],
                "cwd": "file:///",
                "env": {},
                "tty": false,
                "arg0": null,
            },
        }))
        .await;

    // Response: the start's answer, and the process's output and exit, in any order, until it
    // closes.
    let mut started = None;
    let mut stdout = Vec::new();
    let mut exited = None;
    loop {
        let answer = exec_server.receive().await.unwrap();
        match answer["method"].as_str() {
            None => started = Some(answer),
            Some("process/output") => {
                let chunk = answer["params"]["chunk"].as_str().unwrap();
                stdout.extend(BASE64_STANDARD.decode(chunk).unwrap());
            }
            Some("process/exited") => exited = Some(answer["params"]["exitCode"].clone()),
            Some("process/closed") => break,
            Some(other) => panic!("The exec server sent {other}"),
        }
    }

    vm.kill().await;
    assert_eq!(
        (started, stdout, exited),
        (
            Some(json!({"id": 1, "result": {"processId": "echo", "sandboxType": "none"}})),
            b"hi\n".to_vec(),
            Some(json!(0))
        )
    );
}
