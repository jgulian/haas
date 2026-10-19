//! The exec-server protocol, served to Codex so that its commands and file operations run in the
//! workspace. Codex connects over WebSocket to the environment its `environments.toml` names, as
//! JSON-RPC without the `jsonrpc` field. `exec_server/README.md` lists every method.
//!
//! The server is a relay: each request Codex makes, but `initialize`, is parsed as a
//! [`CodexRequest`] and becomes one workspace [`OperationRequest`] for Codex's own exec-server in
//! the guest, [`HANDLER`], with the request, without its ID, as its body. The operation's answer
//! is the guest server's answer, `{"result": …}` or `{"error": …}`, also without its ID, which is
//! parsed as the request's [`CodexAnswer`] and goes back to Codex. A request or answer that
//! doesn't parse is answered with an error. A `process/start` names the model's tool call it
//! runs for.
//!
//! The guest server's notifications have no request to answer, so they never leave the guest.
//! Codex needs them to learn what its processes print and when they end, so once a process has
//! started, the relay reads it with `process/read` operations that wait for its next output, and
//! pushes what each read returns as `process/output`, `process/exited` and `process/closed`
//! ([`ProcessReadResult::notifications`]). Everything Codex is told about a process is then in
//! a logged answer. Start at [`start`].
//!
//! [`ProcessReadResult::notifications`]: super::exec_protocol::ProcessReadResult::notifications
//!
//! Known gap: the guest server's other notifications and requests, `http/request/bodyDelta` and
//! the managed network's, never reach Codex, so a streamed HTTP response or a process started
//! with `networkProxy` doesn't work.

use anyhow::{Context, Result};
use axum::{
    Router,
    extract::{
        State,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    response::Response,
    routing::any,
};
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use tokio::{sync::mpsc, task::JoinSet};
use uuid::Uuid;

use super::{
    CodexToolCall,
    exec_protocol::{
        CodexAnswer, CodexRequest, CodexResult, InitializeResult, ProcessReadParams, RpcError,
    },
};
use crate::{
    harness::relay::{Call, Relay, ask},
    tools::{OperationRequest, WorkspaceRequest, WorkspaceResult, WorkspaceTool},
};

/// The guest program that answers Codex's operations: Codex's own exec-server.
pub(super) const HANDLER: &str = "codex-exec-server";

/// How long one of the relay's reads waits for a process's next output before it is sent again.
/// A read returns as soon as the process prints, exits or closes, so this only bounds how long
/// one operation stays open.
const READ_WAIT_MS: u64 = 24 * 60 * 60 * 1000;

/// The JSON-RPC error code for a request Codex sent that the relay can't follow.
const INVALID_REQUEST: i64 = -32600;

/// The JSON-RPC error code for a request the workspace couldn't answer.
const INTERNAL_ERROR: i64 = -32603;

/// An exec-server whose URL Codex's `environments.toml` names, and whose calls are workspace
/// requests.
pub(super) type ExecServer = Relay<ExecRequest, WorkspaceResult>;

type WorkspaceCalls = mpsc::Sender<Call<ExecRequest, WorkspaceResult>>;

/// A workspace request Codex made, or the relay made for it, and the model's tool call it runs
/// for when Codex names one: a process's start names its call, nothing else does.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct ExecRequest {
    pub(super) workspace: WorkspaceRequest,
    pub(super) tool_call: Option<CodexToolCall>,
}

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

/// Answers one connection until Codex closes it, which stops waiting on its requests and
/// processes. Notifications from Codex, which are only `initialized`, are dropped. A connection
/// that resumes an earlier session is refused, since the relay keeps nothing of a closed one.
async fn serve(socket: WebSocket, calls: WorkspaceCalls) -> Result<()> {
    let (mut sink, mut stream) = socket.split();
    let (outgoing, mut unsent) = mpsc::unbounded_channel::<Value>();
    let mut running = JoinSet::new();
    let reader = async {
        while let Some(message) = stream.next().await {
            while running.try_join_next().is_some() {}
            let Message::Text(text) = message? else {
                continue;
            };
            let mut message: Value = serde_json::from_str(&text)
                .with_context(|| format!("parse Codex's message {text:?}"))?;
            let Some(id) = message
                .as_object_mut()
                .and_then(|message| message.remove("id"))
            else {
                continue;
            };
            let answer = match serde_json::from_value(message) {
                Err(error) => error_answer(INVALID_REQUEST, error.to_string()),
                Ok(CodexRequest::Initialize(initialize)) => match initialize.resume_session_id {
                    Some(_) => error_answer(INTERNAL_ERROR, "the relay can't resume a session"),
                    None => {
                        CodexAnswer::Result(Box::new(CodexResult::Initialize(InitializeResult {
                            session_id: Uuid::new_v4().to_string(),
                            environment_info: None,
                        })))
                    }
                },
                Ok(request) => {
                    running.spawn(relay(id, request, calls.clone(), outgoing.clone()));
                    continue;
                }
            };
            outgoing
                .send(response(id, &answer))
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

/// Passes Codex's `request`, whose ID is `id`, to the guest server and its answer back. A
/// process that started is then read until it closes.
async fn relay(
    id: Value,
    request: CodexRequest,
    calls: WorkspaceCalls,
    outgoing: mpsc::UnboundedSender<Value>,
) {
    let started = match &request {
        CodexRequest::ProcessStart(start) => Some(start.process_id.clone()),
        _ => None,
    };
    let tool_call = match &request {
        CodexRequest::ProcessStart(start) => start.metadata.as_ref().and_then(|metadata| {
            Some(CodexToolCall {
                thread: metadata.thread_id.clone()?,
                call_id: metadata.tool_call_id.clone()?,
            })
        }),
        _ => None,
    };
    let Some(answer) = ask_guest(&calls, &request, tool_call).await else {
        return;
    };
    let started = started.filter(|_| matches!(answer, CodexAnswer::Result(_)));
    // Fails only once Codex has disconnected, and then nobody waits for the answer.
    let _ = outgoing.send(response(id, &answer));
    if let Some(process_id) = started {
        push_events(process_id, &calls, &outgoing).await;
    }
}

/// Reads the started process `process_id` until it closes, pushing what each read returns to
/// Codex. A read the guest server refuses ends it; Codex then finds the gap in the process's
/// sequence and reads it itself.
async fn push_events(
    process_id: String,
    calls: &WorkspaceCalls,
    outgoing: &mpsc::UnboundedSender<Value>,
) {
    let mut last_seq = 0;
    let mut exit_pushed = false;
    loop {
        let read = CodexRequest::ProcessRead(ProcessReadParams {
            process_id: process_id.clone(),
            after_seq: Some(last_seq),
            max_bytes: None,
            wait_ms: Some(READ_WAIT_MS),
        });
        let Some(answer) = ask_guest(calls, &read, None).await else {
            return;
        };
        let read = match answer {
            CodexAnswer::Result(result) => match *result {
                CodexResult::ProcessRead(read) => read,
                other => panic!("a read's answer parses as a read's result, not {other:?}"),
            },
            CodexAnswer::Error(error) => {
                tracing::warn!(?error, "Codex's exec-server refused a read");
                return;
            }
        };
        for notification in read.notifications(&process_id, last_seq, exit_pushed) {
            // Fails only once Codex has disconnected, and then nobody waits for the process.
            let _ = outgoing
                .send(serde_json::to_value(notification).expect("a notification encodes as JSON"));
        }
        exit_pushed |= read.exited;
        last_seq = read.next_seq.saturating_sub(1).max(last_seq);
        if read.closed {
            return;
        }
    }
}

/// The response to request `id`.
fn response(id: Value, answer: &CodexAnswer) -> Value {
    let mut response = serde_json::to_value(answer).expect("an answer encodes as JSON");
    response["id"] = id;
    response
}

fn error_answer(code: i64, message: impl Into<String>) -> CodexAnswer {
    CodexAnswer::Error(RpcError {
        code,
        data: None,
        message: message.into(),
    })
}

/// Asks the relay's owner to have the guest server answer `request` for `tool_call`: its answer,
/// an error answer when the workspace or the guest server answered in a way that doesn't parse,
/// or `None` once the owner is gone.
async fn ask_guest(
    calls: &WorkspaceCalls,
    request: &CodexRequest,
    tool_call: Option<CodexToolCall>,
) -> Option<CodexAnswer> {
    let workspace = WorkspaceRequest {
        tool: WorkspaceTool::Operation(OperationRequest {
            handler: HANDLER.to_owned(),
            body: serde_json::to_value(request).expect("a request encodes as JSON"),
        }),
        checkpoint: false,
    };
    let result = ask(
        calls,
        ExecRequest {
            workspace,
            tool_call,
        },
    )
    .await?;
    Some(match result {
        WorkspaceResult::Operation(answer) => request
            .answer(answer)
            .unwrap_or_else(|error| error_answer(INTERNAL_ERROR, error.to_string())),
        WorkspaceResult::Error(error) => error_answer(INTERNAL_ERROR, error),
        other => error_answer(
            INTERNAL_ERROR,
            format!("the workspace answered with {other:?}"),
        ),
    })
}
