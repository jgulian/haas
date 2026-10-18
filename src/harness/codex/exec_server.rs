//! The exec-server protocol, served to Codex so that its commands run in the workspace. Codex
//! connects over WebSocket to the environment `environment/add` names, as JSON-RPC without the
//! `jsonrpc` field. Each process it starts becomes one `shell` request for the relay's owner,
//! which runs the command to completion; its answer is pushed to Codex as `process/output`,
//! `process/exited` and `process/closed`. Codex's `exec_command` waits on its own yield time, so a
//! long command shows the model as still running until it exits. Processes that read input, with
//! a terminal or piped standard input, are refused: feeding one would mean polling the workspace's
//! `write_stdin`, which waits a fixed time instead of for output. File operations are not served
//! yet. Start at [`start`].

use std::collections::{BTreeMap, HashMap};

use anyhow::{Context, Result, bail};
use axum::{
    Router,
    extract::{
        State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    response::Response,
    routing::any,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::{
    sync::mpsc,
    task::{AbortHandle, JoinSet},
};
use url::Url;
use uuid::Uuid;

use crate::{
    harness::relay::{Call, Relay, ask},
    tools::{AfterExit, ShellRequest, WorkspaceRequest, WorkspaceResult, WorkspaceTool},
};

/// An exec-server whose URL `environment/add` takes, and whose calls are workspace requests.
pub(super) type ExecServer = Relay<WorkspaceRequest, WorkspaceResult>;

type WorkspaceCalls = mpsc::Sender<Call<WorkspaceRequest, WorkspaceResult>>;

/// A request or notification from Codex.
#[derive(Deserialize)]
struct Incoming {
    id: Option<Value>,
    method: String,
    #[serde(default)]
    params: Value,
}

/// `process/start`'s parameters, as far as the workspace can follow them. Codex's `envPolicy`
/// inherits the workspace's own environment, which the workspace does anyway.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ProcessStart {
    process_id: String,
    argv: Vec<String>,
    /// A `file://` URI.
    cwd: String,
    #[serde(default)]
    env: BTreeMap<String, String>,
    tty: bool,
    pipe_stdin: bool,
}

/// The parameters of `process/write` and `process/terminate`, as far as they are followed.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ProcessParams {
    process_id: String,
}

/// One connection's processes, by Codex's process ID, each finished once its command exited.
type Processes = HashMap<String, AbortHandle>;

/// Starts the exec-server.
///
/// # Errors
/// No port can be bound.
pub(super) async fn start() -> Result<ExecServer> {
    Relay::start("ws", "", |calls| {
        Router::new().route("/", any(upgrade)).with_state(calls)
    })
    .await
}

async fn upgrade(State(calls): State<WorkspaceCalls>, upgrade: WebSocketUpgrade) -> Response {
    upgrade.on_upgrade(|socket| async move {
        if let Err(error) = serve(socket, calls).await {
            tracing::warn!(%error, "Codex's exec-server connection failed");
        }
    })
}

/// Answers one connection until Codex closes it, which stops waiting on its processes.
async fn serve(socket: WebSocket, calls: WorkspaceCalls) -> Result<()> {
    let (mut sink, mut stream) = socket.split();
    let (outgoing, mut unsent) = mpsc::unbounded_channel::<Value>();
    let mut processes = Processes::new();
    let mut running = JoinSet::new();
    let reader = async {
        while let Some(message) = stream.next().await {
            let Message::Text(text) = message? else {
                continue;
            };
            let incoming: Incoming = serde_json::from_str(&text)
                .with_context(|| format!("parse Codex's message {text:?}"))?;
            let Some(id) = incoming.id else {
                continue;
            };
            let answer = match handle(
                &incoming.method,
                incoming.params,
                &calls,
                &outgoing,
                &mut processes,
                &mut running,
            ) {
                Ok(result) => json!({"id": id, "result": result}),
                Err(error) => {
                    json!({"id": id, "error": {"code": -32600, "message": format!("{error:#}")}})
                }
            };
            // The process a `process/start` answer names may notify right after it, so the
            // answer goes first.
            outgoing
                .send(answer)
                .expect("the writer runs while the reader does");
        }
        anyhow::Ok(())
    };
    let writer = async {
        while let Some(message) = unsent.recv().await {
            sink.send(Message::Text(message.to_string().into())).await?;
        }
        anyhow::Ok(())
    };
    tokio::select! {
        read = reader => read,
        written = writer => written,
    }
}

/// Answers one request. A started process runs in `running`, notifying through `outgoing`.
fn handle(
    method: &str,
    params: Value,
    calls: &WorkspaceCalls,
    outgoing: &mpsc::UnboundedSender<Value>,
    processes: &mut Processes,
    running: &mut JoinSet<()>,
) -> Result<Value> {
    match method {
        "initialize" => Ok(json!({"sessionId": Uuid::new_v4().to_string()})),
        "process/start" => {
            let start: ProcessStart = serde_json::from_value(params)?;
            let shell = start.shell_request()?;
            let process = running.spawn(run_process(
                start.process_id.clone(),
                shell,
                calls.clone(),
                outgoing.clone(),
            ));
            processes.insert(start.process_id.clone(), process);
            Ok(json!({"processId": start.process_id}))
        }
        "process/write" => {
            let write: ProcessParams = serde_json::from_value(params)?;
            let status = if processes.contains_key(&write.process_id) {
                "stdinClosed"
            } else {
                "unknownProcess"
            };
            Ok(json!({"status": status}))
        }
        "process/terminate" => {
            let terminate: ProcessParams = serde_json::from_value(params)?;
            match processes.get(&terminate.process_id) {
                Some(process) if !process.is_finished() => {
                    bail!("the workspace can't stop a running command")
                }
                _ => {
                    processes.remove(&terminate.process_id);
                    Ok(json!({"running": false}))
                }
            }
        }
        _ => bail!("{method} is not supported"),
    }
}

impl ProcessStart {
    /// The workspace request that runs the process to completion. Codex's environment variables
    /// ride along through `env`, since a workspace command takes none of its own.
    ///
    /// # Errors
    /// The process reads input, or its `cwd` is not a UTF-8 file URI.
    fn shell_request(&self) -> Result<ShellRequest> {
        if self.tty || self.pipe_stdin {
            bail!("the workspace only runs commands that read no input");
        }
        let Ok(workdir) = Url::parse(&self.cwd)?.to_file_path() else {
            bail!("{} is not a file URI", self.cwd);
        };
        let Some(workdir) = workdir.to_str() else {
            bail!("{} is not UTF-8", workdir.display());
        };
        let mut argv = Vec::new();
        if !self.env.is_empty() {
            argv.push("env".to_owned());
            argv.extend(
                self.env
                    .iter()
                    .map(|(name, value)| format!("{name}={value}")),
            );
        }
        argv.extend(self.argv.iter().cloned());
        Ok(ShellRequest {
            argv,
            workdir: workdir.to_owned(),
            stdin: None,
            tty: false,
            yield_time_ms: None,
            timeout_ms: None,
            after_exit: AfterExit::KillGroup,
        })
    }
}

/// Runs one process through the workspace, then pushes what it printed and how it exited to
/// Codex. A command the workspace couldn't run exits with code -1, printing why to its standard
/// error.
async fn run_process(
    process_id: String,
    shell: ShellRequest,
    calls: WorkspaceCalls,
    outgoing: mpsc::UnboundedSender<Value>,
) {
    let mut seq = 0;
    let mut notify = |method: &str, mut params: Value| {
        seq += 1;
        params["processId"] = json!(process_id);
        params["seq"] = json!(seq);
        // Fails only once Codex has disconnected, and then nobody waits for the process.
        let _ = outgoing.send(json!({"method": method, "params": params}));
    };
    let request = WorkspaceRequest {
        tool: WorkspaceTool::Shell(shell),
        checkpoint: false,
    };
    let Some(result) = ask(&calls, request).await else {
        return;
    };
    let (stream, output, exit_code) = match result {
        WorkspaceResult::Command(command) => (
            "stdout",
            command.output,
            command
                .exit_code
                .expect("a shell request without a yield time is answered once its command exits"),
        ),
        WorkspaceResult::Error(error) => ("stderr", format!("haas: {error}\n"), -1),
        other => panic!("the workspace answered a command with {other:?}"),
    };
    if !output.is_empty() {
        let chunk = STANDARD.encode(output);
        notify("process/output", json!({"stream": stream, "chunk": chunk}));
    }
    notify(
        "process/exited",
        json!({"exitCode": exit_code, "sandboxDenied": false}),
    );
    notify("process/closed", json!({}));
}
