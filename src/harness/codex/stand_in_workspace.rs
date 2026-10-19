//! A harness microVM standing in for a workspace's VM in tests, so that Codex's workspace
//! requests really run: Codex's own exec-server, started in it, answers its operations as the
//! workspace guest's would, in its own `/workspace`. Start at [`StandInWorkspace::start`].

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::unix::OwnedWriteHalf,
    sync::oneshot,
};

use super::exec_server::{ExecRequest, ExecServer, HANDLER};
use crate::{
    harness::{
        Assets,
        firecracker::{GuestCommand, HARNESS, MicroVm},
    },
    tools::{OperationRequest, WorkspaceResult, WorkspaceTool},
    workspace::qemu::GUEST_WORKSPACE,
};

/// Codex's exec-server in a microVM of its own. Owns the microVM.
pub(in crate::harness) struct StandInWorkspace {
    vm: MicroVm,
    stdin: tokio::sync::Mutex<OwnedWriteHalf>,
    /// Answers still to come, by the ID their request was sent with.
    waiting: Arc<Mutex<HashMap<u64, oneshot::Sender<Value>>>>,
    next_id: Mutex<u64>,
}

impl StandInWorkspace {
    /// Boots the stand-in, with an empty `/workspace`, and initializes its exec-server's session.
    /// Its notifications are dropped, as the workspace guest's are.
    pub(in crate::harness) async fn start() -> Arc<Self> {
        let vm = MicroVm::boot(&Assets::built(), HARNESS).await.unwrap();
        let made = vm
            .run(&GuestCommand::new(["mkdir", "-p", GUEST_WORKSPACE]))
            .await
            .unwrap();
        assert_eq!(made.exit_code, 0, "{made:?}");
        let stdio = vm
            .spawn(&GuestCommand::new([
                "codex",
                "exec-server",
                "--listen",
                "stdio",
                "--concurrent-requests",
                "64",
            ]))
            .await
            .unwrap();
        let (stdout, mut stdin) = stdio.into_split();
        let mut stdout = BufReader::new(stdout).lines();
        send(
            &mut stdin,
            &json!({"id": 1, "method": "initialize", "params": {"clientName": "haas"}}),
        )
        .await;
        stdout.next_line().await.unwrap().unwrap();
        send(&mut stdin, &json!({"method": "initialized", "params": {}})).await;

        let waiting = Arc::new(Mutex::new(HashMap::<u64, oneshot::Sender<Value>>::new()));
        let answers = waiting.clone();
        tokio::spawn(async move {
            while let Ok(Some(line)) = stdout.next_line().await {
                let mut message: Value = serde_json::from_str(&line).unwrap();
                let Some(id) = message.as_object_mut().unwrap().remove("id") else {
                    continue;
                };
                let reply = answers.lock().unwrap().remove(&id.as_u64().unwrap());
                // Fails only once the answer's asker is gone.
                let _ = reply.unwrap().send(message);
            }
        });
        Arc::new(Self {
            vm,
            stdin: tokio::sync::Mutex::new(stdin),
            waiting,
            next_id: Mutex::new(2),
        })
    }

    /// The exec-server's answer to `operation`, as the workspace gives it.
    pub(in crate::harness) async fn answer(&self, operation: &OperationRequest) -> WorkspaceResult {
        assert_eq!(operation.handler, HANDLER);
        let id = {
            let mut next_id = self.next_id.lock().unwrap();
            *next_id += 1;
            *next_id
        };
        let mut message = operation.body.clone();
        message["id"] = json!(id);
        let (reply, answer) = oneshot::channel();
        self.waiting.lock().unwrap().insert(id, reply);
        send(&mut *self.stdin.lock().await, &message).await;
        WorkspaceResult::Operation(answer.await.unwrap())
    }

    /// Answers every request `exec` gets as it comes, until it stops, and sends each one it
    /// answered.
    pub(super) fn serve(
        self: &Arc<Self>,
        mut exec: ExecServer,
    ) -> tokio::sync::mpsc::UnboundedReceiver<ExecRequest> {
        let (answered, requests) = tokio::sync::mpsc::unbounded_channel();
        let workspace = self.clone();
        tokio::spawn(async move {
            while let Ok(call) = exec.next_call().await {
                let WorkspaceTool::Operation(operation) = call.request.workspace.tool.clone()
                else {
                    panic!("Codex asked the workspace for {:?}", call.request.workspace);
                };
                // Fails only once the test stopped looking at the requests.
                let _ = answered.send(call.request.clone());
                let workspace = workspace.clone();
                tokio::spawn(async move {
                    call.answer(workspace.answer(&operation).await);
                });
            }
        });
        requests
    }

    /// The text of the file at `path` in the stand-in.
    pub(super) async fn read(&self, path: &str) -> String {
        let read = self
            .vm
            .run(&GuestCommand::new(["cat", path]))
            .await
            .unwrap();
        assert_eq!(read.exit_code, 0, "{read:?}");
        read.stdout
    }

    /// Writes `text` to the file at `path` in the stand-in.
    pub(super) async fn write(&self, path: &str, text: &str) {
        let mut command = GuestCommand::new(["sh", "-c", r#"cat > "$0""#, path]);
        command.stdin = text.to_owned();
        let written = self.vm.run(&command).await.unwrap();
        assert_eq!(written.exit_code, 0, "{written:?}");
    }
}

/// Writes `message` to the exec-server, one JSON object a line.
async fn send(stdin: &mut OwnedWriteHalf, message: &Value) {
    stdin
        .write_all(format!("{message}\n").as_bytes())
        .await
        .unwrap();
}
