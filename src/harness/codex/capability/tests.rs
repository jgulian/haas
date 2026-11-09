use std::{
    fs,
    num::{NonZeroU16, NonZeroU32},
    time::SystemTime,
};

use base64::{Engine, prelude::BASE64_STANDARD};
use rstest::{fixture, rstest};
use serde_json::json;
use tempfile::TempDir;

use super::ExecServerProgram;
use crate::{
    domain::{Capabilities, Domain, DomainSpecification, QemuSpecification, QemuVm, Resources},
    testing,
};

#[fixture]
async fn exec_server_vm() -> (TempDir, QemuVm) {
    let scratch = testing::scratch();
    let archive = testing::archive(scratch.path(), &[("notes.txt", "hi")]);
    let directory = scratch.path().join("vm");
    fs::create_dir(&directory).unwrap();
    let resources = Resources {
        cpus: NonZeroU16::MIN,
        memory_mib: NonZeroU32::new(256).unwrap(),
        disk_gib: NonZeroU32::MIN,
    };
    let mut specification =
        QemuSpecification::new(testing::alpine_ubuntu(), Some(archive), resources);
    specification.set_time(SystemTime::now());
    let mut capabilities = Capabilities::new();
    capabilities.add(ExecServerProgram::default());
    let vm = QemuVm::boot(specification, capabilities, &directory)
        .await
        .unwrap();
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

#[rstest]
#[tokio::test]
async fn the_exec_server_reads_a_file_in_the_guest(
    #[future(awt)] exec_server_vm: (TempDir, QemuVm),
) {
    let (_scratch, vm) = exec_server_vm;
    let exec_server = vm.get_capability::<ExecServerProgram>().unwrap();

    // Request: the host reads the workspace's notes.
    exec_server
        .send(json!({
            "id": 1,
            "method": "fs/readFile",
            "params": {"path": "file:///workspace/notes.txt"},
        }))
        .await;

    // Response: the notes, in base64.
    let read = exec_server.receive().await.unwrap();

    vm.kill().await;
    assert_eq!(read, json!({"id": 1, "result": {"dataBase64": "aGk="}}));
}

#[rstest]
#[tokio::test]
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
