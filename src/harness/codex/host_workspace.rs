//! This machine standing in for a workspace's VM in tests, so that Codex's workspace requests
//! really run: Codex's own exec-server, started on this machine, answers its operations as the
//! guest's would. Start at [`exec_server_on_host`].

use std::{
    collections::HashMap,
    path::Path,
    process::Stdio,
    sync::{Arc, Mutex},
};

use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStdin, Command},
    sync::{mpsc, oneshot},
};

use super::exec_server::{self, ExecRequest, HANDLER};
use crate::tools::{WorkspaceResult, WorkspaceTool};

/// Answers still to come from the exec-server, by the ID their request was sent with.
type Waiting = Arc<Mutex<HashMap<u64, oneshot::Sender<Value>>>>;

/// Starts an exec-server whose workspace requests this machine answers as they come, with the
/// exec-server of the Codex at `codex`, and returns its URL and each request it answered.
pub(super) async fn exec_server_on_host(
    codex: &Path,
) -> (String, mpsc::UnboundedReceiver<ExecRequest>) {
    let mut exec = exec_server::start().await.unwrap();
    let url = exec.url().to_owned();
    let (codex_home, mut handler, stdin, waiting) = start_handler(codex).await;
    let stdin = Arc::new(tokio::sync::Mutex::new(stdin));
    let (answered, requests) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        let mut next_id = 2;
        while let Ok(call) = exec.next_call().await {
            let WorkspaceTool::Operation(operation) = &call.request.workspace.tool else {
                panic!("Codex asked the workspace for {:?}", call.request.workspace);
            };
            assert_eq!(operation.handler, HANDLER);
            let mut message = operation.body.clone();
            message["id"] = json!(next_id);
            let (reply, answer) = oneshot::channel();
            waiting.lock().unwrap().insert(next_id, reply);
            next_id += 1;
            let stdin = stdin.clone();
            // Fails only once the test stopped looking at the requests.
            let _ = answered.send(call.request.clone());
            tokio::spawn(async move {
                send(&mut *stdin.lock().await, &message).await;
                if let Ok(answer) = answer.await {
                    call.answer(WorkspaceResult::Operation(answer));
                }
            });
        }
        handler.kill().await.unwrap();
        drop(codex_home);
    });
    (url, requests)
}

/// Starts Codex's exec-server on stdio and initializes its session. Its answers are sent to
/// whoever waits for them, without their IDs, and its notifications are dropped, as the guest's
/// are.
/// Its home is the returned temporary directory.
async fn start_handler(codex: &Path) -> (TempDir, Child, ChildStdin, Waiting) {
    let codex_home = tempfile::tempdir().unwrap();
    let mut handler = Command::new(codex)
        .args([
            "exec-server",
            "--listen",
            "stdio",
            "--concurrent-requests",
            "64",
        ])
        .env("CODEX_HOME", codex_home.path())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut stdin = handler.stdin.take().unwrap();
    let mut stdout = BufReader::new(handler.stdout.take().unwrap()).lines();
    send(
        &mut stdin,
        &json!({"id": 1, "method": "initialize", "params": {"clientName": "haas"}}),
    )
    .await;
    stdout.next_line().await.unwrap().unwrap();
    send(&mut stdin, &json!({"method": "initialized", "params": {}})).await;

    let waiting = Waiting::default();
    let answers = waiting.clone();
    tokio::spawn(async move {
        while let Some(line) = stdout.next_line().await.unwrap() {
            let mut message: Value = serde_json::from_str(&line).unwrap();
            let Some(id) = message.as_object_mut().unwrap().remove("id") else {
                continue;
            };
            let reply = answers.lock().unwrap().remove(&id.as_u64().unwrap());
            // Fails only once the answer's asker is gone.
            let _ = reply.unwrap().send(message);
        }
    });
    (codex_home, handler, stdin, waiting)
}

/// Writes `message` to the exec-server, one JSON object a line.
async fn send(stdin: &mut ChildStdin, message: &Value) {
    stdin
        .write_all(format!("{message}\n").as_bytes())
        .await
        .unwrap();
}
