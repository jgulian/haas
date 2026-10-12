//! The JSON stored as `event_data` in thread log rows, shared by every unit that reads or writes
//! them and by the Python SDK (`tests/fixtures/event_data.json` pins the encodings), and the
//! [`Harness`] trait the harness manager drives. Implementations never touch the database: the
//! manager claims threads, reads their logs and commits what `advance` returns.

#[cfg(test)]
mod tests;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use utoipa::ToSchema;

use super::Event;
use crate::{
    database::EventId,
    tools::{
        AgentRequest, AgentResponse, CommandTime, Fork, ToolCall, WorkspaceRequest,
        WorkspaceResult, WorkspaceTool,
    },
};

/// Work the harness needs from someone else. Each variant is one answerer, so the variant alone
/// names the row's `target`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Request {
    /// One OpenAI Responses API call (`POST /responses`), as the harness built it.
    Model { body: Value },
    /// The workspace's metadata, or a native tool call translated to one workspace tool call.
    Workspace(WorkspaceRequest),
    /// A native subagent tool call, answered by the harness manager (target `thread`).
    Agent(AgentRequest),
    /// A native tool call the client answers: one of the thread's own tools, however the client
    /// runs it, or a question for the user.
    Client(ToolCall),
}

impl Request {
    /// A stored `request` row's data, which holds the request beside its `native`, split into
    /// the two. A request without `native` gets `null`.
    pub(crate) fn from_stored(mut data: Value) -> serde_json::Result<(Self, Value)> {
        let native = data
            .as_object_mut()
            .and_then(|data| data.remove("native"))
            .unwrap_or(Value::Null);
        Ok((Self::deserialize(&data)?, native))
    }
}

/// A `response` row: written by others and addressed to the harness. Each answer's variant is
/// named after the request it answers.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum Response {
    /// `idempotency_key` identifies one send, so a client retrying it can find the message it
    /// already wrote; the harness ignores it.
    UserMessage {
        text: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        idempotency_key: Option<String>,
    },
    Interrupt {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        idempotency_key: Option<String>,
    },
    /// Every server-sent event's `data` of the Responses API stream, in order. A call that
    /// failed before the model answered is a single `error` event.
    Model {
        events: Vec<Value>,
    },
    /// The workspace's answer, and the requesting thread's command time once it was answered.
    Workspace {
        result: WorkspaceResult,
        command_time: CommandTime,
    },
    /// The answer to an agent request, or a notice from another thread, which has no
    /// `responds_to`.
    Agent(AgentResponse),
    Client(ToolResult),
}

/// A tool call's result. A command that ran and exited non-zero is an `Output`, with the exit
/// status in it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ToolResult {
    Output(String),
    Error(String),
}

/// A tool offered to a thread's model, stored in the thread's `available_tools`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ToolDefinition {
    pub name: String,
    pub description: String,
    /// JSON Schema the model is shown for the tool's arguments.
    pub parameters: Value,
}

/// One stored row of a thread's log.
#[derive(Clone, Debug, PartialEq)]
pub struct LogRow {
    pub id: EventId,
    pub entry: LogEntry,
}

/// A thread log row's content: its type column picks the variant, and `event_data` holds the
/// rest, except `responds_to`, which has its own column. The harness writes requests and logs.
#[derive(Clone, Debug, PartialEq)]
pub enum LogEntry {
    /// `event_data` is the request's JSON with `native` beside its fields. `native` is the
    /// harness's own key for the request, owned by the harness implementation; the harness reads
    /// it back from the row, with the row's ID, so it never tracks IDs itself.
    Request { request: Request, native: Value },
    /// `responds_to` is the request a result answers, and `None` for user messages and
    /// interrupts.
    Response {
        response: Response,
        responds_to: Option<EventId>,
    },
    /// Harness output that answers nothing, as `{"event", "native"}`; `native` is owned by the
    /// harness implementation. An empty batch writes one with neither, stored as `null`.
    Log {
        event: Option<Event>,
        native: Option<Value>,
    },
    /// Records that a rollback deleted every event from `from` up to this row. Harnesses skip it.
    Rollback { from: EventId },
}

impl LogEntry {
    /// A checkpoint request or its answer. The harness manager adds these, and no harness sees
    /// them.
    pub(super) fn is_checkpoint(&self) -> bool {
        matches!(
            self,
            Self::Request {
                request: Request::Workspace(WorkspaceRequest {
                    tool: WorkspaceTool::Checkpoint,
                    ..
                }),
                ..
            } | Self::Response {
                response: Response::Workspace {
                    result: WorkspaceResult::Checkpoint,
                    ..
                },
                ..
            }
        )
    }
}

/// A thread's fixed configuration: what the harness needs to run, and nothing used for routing.
#[derive(Clone, Debug, PartialEq)]
pub struct ThreadConfiguration {
    pub system_prompt: Option<String>,
    pub tools: Vec<ToolDefinition>,
    /// The model that answers the thread's model requests. OpenCode names it to the model and
    /// chooses its base prompt by it; both harnesses put it in their requests.
    pub model: String,
    /// The name the thread's parent gave it. A child spawned with Codex's multi-agent v2 tools
    /// is named by its agent path, which its own children's paths extend; OpenCode ignores it.
    pub name: Option<String>,
    /// OpenCode's agent profile, such as `explore`, sent with each message. Codex's app-server
    /// has no parameter for one, so Codex ignores it.
    pub agent: Option<String>,
    /// Codex's reasoning effort, sent as `effort` with each turn. OpenCode has no field for it,
    /// so OpenCode ignores it.
    pub reasoning_effort: Option<String>,
    /// The thread's [`crate::database::ThreadMetadata::depth`].
    pub depth: u32,
}

/// What one [`Harness::advance`] produced.
#[derive(Debug)]
pub struct Advanced {
    /// New log entries, in order, for the harness manager to commit.
    pub entries: Vec<LogEntry>,
    /// When the session must advance again even if no row arrives, in Unix milliseconds: work
    /// that waits on time rather than on a request, such as a script's timer. A session with
    /// one is not idle. The harness manager calls `advance` with no new rows once it is due, so
    /// timing is only as exact as its polling, and a lost lease delays it to the next claim.
    pub wake_at: Option<u64>,
}

/// A harness implementation. The harness manager holds a [`Harness::Session`] for as long as it
/// holds the thread's lease, and drops it after a stale commit, a rollback or any error, so the
/// next claim reopens it from the log.
#[async_trait]
pub trait Harness {
    /// A running session, owned by one harness manager while it holds the thread's lease.
    type Session: Send;

    /// Start a session, or rebuild a frozen one from its log. A new thread has an empty history.
    async fn open(
        &self,
        thread: &ThreadConfiguration,
        history: &[LogRow],
    ) -> Result<Self::Session, ()>;

    /// Read the log rows added since the session last saw the log, and run until the session
    /// needs something from outside. The session is waiting if any request it wrote is
    /// unanswered or it returned a wake time, and idle otherwise.
    ///
    /// `rows` are in log order and include the entries the previous `advance` returned, now
    /// committed with their IDs. The harness manager drops a session after a stale commit, a
    /// rollback or any error, so `rows` never hold a rollback.
    async fn advance(&self, session: &mut Self::Session, rows: Vec<LogRow>)
    -> Result<Advanced, ()>;

    /// Release the running session. The log is enough to open it again on any harness manager.
    async fn freeze(&self, session: Self::Session) -> Result<(), ()>;

    /// The rows a child forked from a thread starts its log with, built from the thread's
    /// `history` alone: no session needs to be open, here or anywhere. The rows keep their event
    /// IDs, so responses still name their requests. `Fork::None` gives an empty log; `None`
    /// means this harness can't fork that way.
    fn fork(history: &[LogRow], fork: Fork) -> Option<Vec<LogRow>>;
}
