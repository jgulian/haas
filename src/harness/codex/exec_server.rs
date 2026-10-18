//! The exec-server protocol, served to Codex so that its commands and file operations run in the
//! workspace. Codex connects over WebSocket to the environment its `environments.toml` names, as
//! JSON-RPC without the `jsonrpc` field, and each request becomes workspace requests for the
//! relay's owner to answer.
//!
//! Each process Codex starts becomes one `shell` request, which runs the command to completion;
//! its answer is pushed to Codex as `process/output`, `process/exited` and `process/closed`.
//! Codex's `exec_command` waits on its own yield time, so a long command shows the model as still
//! running until it exits. Processes that read input, with a terminal or piped standard input,
//! are refused: feeding one would mean polling the workspace's `write_stdin`, which waits a fixed
//! time instead of for output. Each process's request names the model's tool call it runs for.
//! [`files`] answers file operations. Start at [`start`].
mod files;

use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
};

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

use super::CodexToolCall;
use crate::{
    file_store::FileStore,
    harness::relay::{Call, Relay, ask},
    tools::{AfterExit, ShellRequest, WorkspaceRequest, WorkspaceResult, WorkspaceTool},
};

/// The JSON-RPC error code Codex reads as a missing file.
const NOT_FOUND: i64 = -32004;

/// The JSON-RPC error code Codex reads as invalid input.
const INVALID_REQUEST: i64 = -32600;

/// The JSON-RPC error code for any other failure.
const INTERNAL_ERROR: i64 = -32603;

/// An exec-server whose URL Codex's `environments.toml` names, and whose calls are workspace
/// requests.
pub(super) type ExecServer = Relay<ExecRequest, WorkspaceResult>;

/// Where the exec-server asks for workspace requests: its relay's [`Relay::caller`].
pub(super) type WorkspaceCalls = mpsc::Sender<Call<ExecRequest, WorkspaceResult>>;

/// A workspace request Codex made, and the model's tool call it runs for when Codex names one: a
/// process names its call, a file operation doesn't.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct ExecRequest {
    pub(super) workspace: WorkspaceRequest,
    pub(super) tool_call: Option<CodexToolCall>,
}

/// How a process Codex started ended, from the workspace's answer to its command. A command the
/// workspace couldn't run exits with code -1, printing why to its standard error.
pub(super) struct ProcessEnd {
    pub(super) output: String,
    pub(super) printed_to_stderr: bool,
    pub(super) exit_code: i32,
    pub(super) wall_time_ms: u64,
}

/// A request or notification from Codex.
#[derive(Deserialize)]
struct Incoming {
    id: Option<Value>,
    method: String,
    #[serde(default)]
    params: Value,
}

/// An error answer, whose code Codex turns into an I/O error's kind.
#[derive(Debug, Deserialize)]
struct ErrorAnswer {
    code: i64,
    message: String,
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
    metadata: Option<ProcessMetadata>,
}

/// The tool call a process runs for, in `process/start`'s parameters.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ProcessMetadata {
    thread_id: String,
    tool_call_id: String,
}

/// The parameters of `process/write` and `process/terminate`, as far as they are followed.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ProcessParams {
    process_id: String,
}

/// One connection's processes, by Codex's process ID, each finished once its command exited.
type Processes = HashMap<String, AbortHandle>;

/// Starts the exec-server. File operations move file contents through `file_store`.
///
/// # Errors
/// No port can be bound.
pub(super) async fn start(file_store: Arc<dyn FileStore>) -> Result<ExecServer> {
    Relay::start("ws", "", |calls| {
        Router::new()
            .route("/", any(upgrade))
            .with_state((calls, file_store))
    })
    .await
}

async fn upgrade(
    State((calls, file_store)): State<(WorkspaceCalls, Arc<dyn FileStore>)>,
    upgrade: WebSocketUpgrade,
) -> Response {
    upgrade.on_upgrade(|socket| async move {
        if let Err(error) = serve(socket, calls, file_store).await {
            tracing::warn!(%error, "Codex's exec-server connection failed");
        }
    })
}

/// Answers Codex's file operation `method` with `params` as the exec-server does, asking the
/// workspace through `calls`: its result, or the message of the error Codex would get.
pub(super) async fn answer_file_operation(
    method: &str,
    params: Value,
    calls: &WorkspaceCalls,
    file_store: &dyn FileStore,
) -> Result<Value, String> {
    files::answer(method, params, calls, file_store)
        .await
        .map_err(|error| error.message)
}

/// Answers one connection until Codex closes it, which stops waiting on its processes and file
/// operations.
async fn serve(
    socket: WebSocket,
    calls: WorkspaceCalls,
    file_store: Arc<dyn FileStore>,
) -> Result<()> {
    let (mut sink, mut stream) = socket.split();
    let (outgoing, mut unsent) = mpsc::unbounded_channel::<Value>();
    let mut processes = Processes::new();
    let mut running = JoinSet::new();
    let reader = async {
        while let Some(message) = stream.next().await {
            while running.try_join_next().is_some() {}
            let Message::Text(text) = message? else {
                continue;
            };
            let incoming: Incoming = serde_json::from_str(&text)
                .with_context(|| format!("parse Codex's message {text:?}"))?;
            let Some(id) = incoming.id else {
                continue;
            };
            if incoming.method.starts_with("fs/") {
                let calls = calls.clone();
                let file_store = file_store.clone();
                let outgoing = outgoing.clone();
                running.spawn(async move {
                    let answer =
                        files::answer(&incoming.method, incoming.params, &calls, &*file_store)
                            .await;
                    // Fails only once Codex has disconnected, and then nobody waits for it.
                    let _ = outgoing.send(response(id, answer));
                });
                continue;
            }
            let answer = handle(
                &incoming.method,
                incoming.params,
                &calls,
                &outgoing,
                &mut processes,
                &mut running,
            );
            // The process a `process/start` answer names may notify right after it, so the
            // answer goes first.
            outgoing
                .send(response(id, answer))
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

/// The response to request `id`.
fn response(id: Value, answer: Result<Value, ErrorAnswer>) -> Value {
    match answer {
        Ok(result) => json!({"id": id, "result": result}),
        Err(ErrorAnswer { code, message }) => {
            json!({"id": id, "error": {"code": code, "message": message}})
        }
    }
}

/// Answers a request that isn't a file operation. A started process runs in `running`,
/// notifying through `outgoing`.
fn handle(
    method: &str,
    params: Value,
    calls: &WorkspaceCalls,
    outgoing: &mpsc::UnboundedSender<Value>,
    processes: &mut Processes,
    running: &mut JoinSet<()>,
) -> Result<Value, ErrorAnswer> {
    match method {
        "initialize" => Ok(json!({"sessionId": Uuid::new_v4().to_string()})),
        "process/start" => {
            let start: ProcessStart = serde_json::from_value(params)?;
            let shell = start.shell_request()?;
            let tool_call = start.metadata.map(|metadata| CodexToolCall {
                thread: metadata.thread_id,
                call_id: metadata.tool_call_id,
            });
            let process = running.spawn(run_process(
                start.process_id.clone(),
                shell,
                tool_call,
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
                Some(process) if !process.is_finished() => Err(ErrorAnswer::invalid_request(
                    "the workspace can't stop a running command",
                )),
                _ => {
                    processes.remove(&terminate.process_id);
                    Ok(json!({"running": false}))
                }
            }
        }
        _ => Err(ErrorAnswer::invalid_request(format!(
            "{method} is not supported"
        ))),
    }
}

impl ErrorAnswer {
    fn invalid_request(message: impl Into<String>) -> Self {
        Self {
            code: INVALID_REQUEST,
            message: message.into(),
        }
    }

    fn internal_error(message: impl Into<String>) -> Self {
        Self {
            code: INTERNAL_ERROR,
            message: message.into(),
        }
    }
}

/// Anything Codex sent that can't be followed is an invalid request.
impl<E: Into<anyhow::Error>> From<E> for ErrorAnswer {
    fn from(error: E) -> Self {
        Self::invalid_request(format!("{:#}", error.into()))
    }
}

impl ProcessStart {
    /// The workspace request that runs the process. Codex's environment variables ride along
    /// through `env`, since a workspace command takes none of its own.
    ///
    /// # Errors
    /// The process reads input, or its `cwd` is not a UTF-8 file URI.
    fn shell_request(&self) -> Result<ShellRequest> {
        if self.tty || self.pipe_stdin {
            bail!("the workspace only runs commands that read no input");
        }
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
        Ok(shell(argv, workspace_path(&self.cwd)?))
    }
}

/// A workspace request that runs `argv` in `workdir` to completion, reading no input.
fn shell(argv: Vec<String>, workdir: String) -> ShellRequest {
    ShellRequest {
        argv,
        workdir,
        stdin: None,
        tty: false,
        yield_time_ms: None,
        timeout_ms: None,
        after_exit: AfterExit::KillGroup,
    }
}

/// The workspace path a `file://` URI names.
///
/// # Errors
/// The URI is not a UTF-8 file URI.
fn workspace_path(uri: &str) -> Result<String> {
    let Ok(path) = Url::parse(uri)?.to_file_path() else {
        bail!("{uri} is not a file URI");
    };
    let Ok(path) = path.into_os_string().into_string() else {
        bail!("{uri} is not UTF-8");
    };
    Ok(path)
}

/// Asks the relay's owner to run `tool` in the workspace for `tool_call`: `None` once the owner
/// is gone.
async fn ask_workspace(
    calls: &WorkspaceCalls,
    tool: WorkspaceTool,
    tool_call: Option<CodexToolCall>,
) -> Option<WorkspaceResult> {
    let workspace = WorkspaceRequest {
        tool,
        checkpoint: false,
    };
    ask(
        calls,
        ExecRequest {
            workspace,
            tool_call,
        },
    )
    .await
}

impl From<WorkspaceResult> for ProcessEnd {
    fn from(result: WorkspaceResult) -> Self {
        match result {
            WorkspaceResult::Command(command) => Self {
                output: command.output,
                printed_to_stderr: false,
                exit_code: command.exit_code.expect(
                    "a shell request without a yield time is answered once its command exits",
                ),
                wall_time_ms: command.wall_time_ms,
            },
            WorkspaceResult::Error(error) => Self {
                output: format!("haas: {error}\n"),
                printed_to_stderr: true,
                exit_code: -1,
                wall_time_ms: 0,
            },
            other => panic!("the workspace answered a command with {other:?}"),
        }
    }
}

/// Runs one process for `tool_call` through the workspace, then pushes what it printed and how it
/// exited to Codex.
async fn run_process(
    process_id: String,
    shell: ShellRequest,
    tool_call: Option<CodexToolCall>,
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
    let Some(result) = ask_workspace(&calls, WorkspaceTool::Shell(shell), tool_call).await else {
        return;
    };
    let end = ProcessEnd::from(result);
    if !end.output.is_empty() {
        let stream = if end.printed_to_stderr {
            "stderr"
        } else {
            "stdout"
        };
        let chunk = STANDARD.encode(end.output);
        notify("process/output", json!({"stream": stream, "chunk": chunk}));
    }
    notify(
        "process/exited",
        json!({"exitCode": end.exit_code, "sandboxDenied": false}),
    );
    notify("process/closed", json!({}));
}
