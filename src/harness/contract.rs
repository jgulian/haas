//! The JSON stored as `event_data` in thread log rows, shared by every unit that reads or writes
//! them and by the Python SDK (`tests/fixtures/event_data.json` pins the encodings), and the
//! contract between the harness manager and a harness: [`Harness`] opens a [`Tree`] of threads
//! from their logs, which the manager drives.

use anyhow::Result;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use utoipa::ToSchema;

use super::{Event, firecracker::MicroVm, relay::Call};
use crate::{
    database::{self, EntryType, EventId, NewEntry, Target, ThreadId, ThreadRecord},
    tools::{CommandTime, ToolCall, WorkspaceRequest, WorkspaceResult, WorkspaceTool},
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
    /// A native tool call the client answers: one of the thread's own tools, however the client
    /// runs it, or a question for the user.
    Client(ToolCall),
}

impl Request {
    /// Who answers the request.
    pub(super) fn target(&self) -> Target {
        match self {
            Self::Model { .. } => Target::Model,
            Self::Workspace(_) => Target::Workspace,
            Self::Client(_) => Target::Client,
        }
    }

    /// The `request` row that logs the request beside its `native`.
    pub(super) fn to_stored(&self, native: &Value) -> NewEntry {
        let mut data = serde_json::to_value(self).expect("a request encodes as JSON");
        data["native"] = native.clone();
        NewEntry::Request {
            target: self.target(),
            data,
        }
    }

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

impl LogRow {
    /// A stored row as a harness reads it, or `None` for the rows a harness never sees: a
    /// client's, and checkpoint requests and their answers, which the harness manager adds.
    ///
    /// # Panics
    /// The row's `event_data` doesn't fit its type, which only a writer outside HaaS can cause.
    pub(super) fn from_stored(row: database::LogRow) -> Option<Self> {
        if row.issuer == database::Issuer::Client {
            return None;
        }
        let data = row.data;
        let entry = match row.entry_type {
            EntryType::Request => {
                let (request, native) =
                    Request::from_stored(data).expect("a request row holds a request");
                LogEntry::Request { request, native }
            }
            EntryType::Response => LogEntry::Response {
                response: Response::deserialize(&data).expect("a response row holds a response"),
                responds_to: row.responds_to,
            },
            EntryType::Log => LogEntry::Log {
                event: Option::<Event>::deserialize(&data["event"])
                    .expect("a log row's event is an event"),
                native: Some(data["native"].clone()).filter(|native| !native.is_null()),
            },
            EntryType::Rollback => LogEntry::Rollback {
                from: EventId::deserialize(&data["from"]).expect("a rollback names its start"),
            },
        };
        let checkpoint = matches!(
            &entry,
            LogEntry::Request {
                request: Request::Workspace(WorkspaceRequest {
                    tool: WorkspaceTool::Checkpoint,
                    ..
                }),
                ..
            } | LogEntry::Response {
                response: Response::Workspace {
                    result: WorkspaceResult::Checkpoint,
                    ..
                },
                ..
            }
        );

        (!checkpoint).then_some(Self {
            id: row.event_id,
            entry,
        })
    }
}

/// One `log` row a harness wrote: a line of its own record, `native`, the event it records, and
/// when the harness wrote it, in Unix milliseconds on the harness's clock.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct HarnessLog {
    pub(super) event: Option<Event>,
    pub(super) native: Value,
    pub(super) harness_time: i64,
}

impl HarnessLog {
    /// The row that logs it.
    pub(super) fn to_stored(&self) -> NewEntry {
        NewEntry::Log {
            data: json!({"event": self.event, "native": self.native}),
            harness_time: Some(self.harness_time),
        }
    }
}

/// One thread of a tree as the harness manager opens it: what it was created with, and its log
/// as a harness reads it.
#[derive(Clone, Debug)]
pub(super) struct ThreadLog {
    pub(super) record: ThreadRecord,
    pub(super) rows: Vec<LogRow>,
}

/// A request one thread's harness made, with `native`, the harness's own key for it.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct ThreadRequest {
    pub(super) thread: ThreadId,
    pub(super) request: Request,
    pub(super) native: Value,
}

/// A thread the harness started as a child of `parent`, as it names it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct ChildThread {
    pub(super) parent: ThreadId,
    pub(super) name: Option<String>,
    pub(super) agent: Option<String>,
}

/// What a [`Tree`] needs next from the harness manager.
#[derive(Debug)]
pub(super) enum Next {
    /// Rows for `thread`'s log, in order, after everything it asked for before.
    Logs {
        thread: ThreadId,
        logs: Vec<HarnessLog>,
    },
    /// A request to log in its thread, and answer with the response its log gets. Calls are
    /// answered in any order, and any number wait at once.
    Call(Call<ThreadRequest, Response>),
    /// A thread to create, answered with its ID before anything is logged in it.
    Child(Call<ChildThread, ThreadId>),
    /// Every thread is idle and nothing waits on an answer, until a user message arrives.
    Idle,
}

/// One harness, as the harness manager runs it: [`Harness::open`] brings a tree of threads back
/// from their logs in a microVM of its own.
pub(super) trait Harness {
    type Tree: Tree;

    /// Opens the tree whose threads are `threads`, parents before their children, in `microvm`,
    /// so that the harness holds exactly what their logs do. A response after a thread's last
    /// harness row that answers nothing is new to it, and is delivered after this returns.
    ///
    /// # Errors
    /// The harness can't start in the microVM.
    async fn open(&self, microvm: MicroVm, threads: Vec<ThreadLog>) -> Result<Self::Tree>;
}

/// A tree of threads a [`Harness`] runs: a root and the children its harness started, all at
/// once.
pub(super) trait Tree {
    /// What the tree needs next. Cancel safe.
    ///
    /// # Errors
    /// The harness failed; the tree is dropped and opened again from the log.
    async fn next(&mut self) -> Result<Next>;

    /// Gives `thread` a user message or an interrupt, which answer no call.
    ///
    /// # Errors
    /// The harness failed.
    async fn deliver(&mut self, thread: ThreadId, response: Response) -> Result<()>;

    /// Stops the idle tree. Everything it holds is in the log.
    ///
    /// # Errors
    /// The harness's microVM can't be stopped.
    async fn freeze(self) -> Result<()>;
}
