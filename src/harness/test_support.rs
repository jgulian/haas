//! Test-only helpers shared by the harness implementations' tests: a thread log that plays the
//! harness manager's and database's part, Responses API streams standing in for the client
//! that answers model requests, a fake Responses API endpoint for the calls a harness makes
//! itself, and local stand-ins for the workspace's `shell` and `read_file`
//! tools.

use std::{
    io::{Read, Write},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::{Arc, Mutex},
    time::Instant,
};

use axum::{
    Router,
    extract::State,
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    routing::post,
};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::net::TcpListener;

use super::contract::{
    Harness, LogEntry, LogRow, Request, Response, ThreadConfiguration, ToolDefinition,
};
use crate::{
    database::{EventId, ModelCaller},
    file_store::{FileStore, LocalFileStore, ObjectKey},
    tools::{
        CommandResult, CommandTime, FileError, WorkspaceMetadata, WorkspaceRequest,
        WorkspaceResult, WorkspaceTool,
    },
};

/// A 1x1 PNG, within every harness's image limits.
pub(super) const PNG: &[u8] = &[
    0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0x00, 0x00, 0x00, 0x0d, 0x49, 0x48, 0x44, 0x52,
    0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x08, 0x06, 0x00, 0x00, 0x00, 0x1f, 0x15, 0xc4,
    0x89, 0x00, 0x00, 0x00, 0x0d, 0x49, 0x44, 0x41, 0x54, 0x78, 0x9c, 0x63, 0xf8, 0xcf, 0xc0, 0xf0,
    0x1f, 0x00, 0x05, 0x00, 0x01, 0xff, 0x89, 0x99, 0x3d, 0x1d, 0x00, 0x00, 0x00, 0x00, 0x49, 0x45,
    0x4e, 0x44, 0xae, 0x42, 0x60, 0x82,
];

/// The log row `id` holding `entry`.
pub(super) fn row(id: i64, entry: LogEntry) -> LogRow {
    LogRow {
        id: EventId(id),
        entry,
    }
}

/// What a fake Responses API endpoint was sent: each call's headers and body.
pub(super) type Received = Arc<Mutex<Vec<(HeaderMap, Value)>>>;

/// Serves `/responses` on a loopback port, answering every call with `status` and `reply`, and
/// returns the endpoint's URL beside what it receives.
pub(super) async fn endpoint(status: StatusCode, reply: &'static str) -> (String, Received) {
    let received = Received::default();
    let app = Router::new()
        .route(
            "/responses",
            post(
                move |State(received): State<Received>, headers: HeaderMap, body: String| async move {
                    let body = serde_json::from_str(&body).unwrap();
                    received.lock().unwrap().push((headers, body));
                    (status, reply).into_response()
                },
            ),
        )
        .with_state(received.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (format!("http://{address}/responses"), received)
}

/// Run a `shell` request on this machine to completion, as the workspace would in its VM.
pub(super) fn run_locally(request: &WorkspaceTool) -> CommandResult {
    let WorkspaceTool::Shell(shell) = request else {
        panic!("only shell requests run locally: {request:?}");
    };
    let start = Instant::now();
    let (mut reader, writer) = std::io::pipe().unwrap();
    let mut child = Command::new(&shell.argv[0])
        .args(&shell.argv[1..])
        .current_dir(&shell.workdir)
        .stdin(Stdio::piped())
        .stdout(writer.try_clone().unwrap())
        .stderr(writer)
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    stdin
        .write_all(shell.stdin.as_deref().unwrap_or_default().as_bytes())
        .unwrap();
    drop(stdin);
    let mut output = Vec::new();
    reader.read_to_end(&mut output).unwrap();
    let status = child.wait().unwrap();
    CommandResult {
        output: String::from_utf8_lossy(&output).into_owned(),
        exit_code: status.code(),
        session_id: None,
        timed_out: false,
        wall_time_ms: start.elapsed().as_millis() as u64,
    }
}

/// A file store in a temporary directory, shared by the stand-in workspace and a harness. A
/// harness started with `TestStore::new().store` reads no files: the directory goes at once.
pub(super) struct TestStore {
    pub(super) store: Arc<LocalFileStore>,
    _directory: TempDir,
}

impl TestStore {
    pub(super) fn new() -> Self {
        let directory = TempDir::new().unwrap();
        Self {
            store: Arc::new(LocalFileStore::open(directory.path()).unwrap()),
            _directory: directory,
        }
    }

    /// Copy the file a `read_file` request names on this machine into the store, as the
    /// workspace would; a missing file is refused.
    pub(super) async fn read_locally(&self, request: &WorkspaceTool) -> WorkspaceResult {
        let WorkspaceTool::ReadFile { path } = request else {
            panic!("only read_file requests are read locally: {request:?}");
        };
        let Ok(bytes) = std::fs::read(path) else {
            return WorkspaceResult::FileError(FileError::Missing);
        };
        let key = format!("files/{}", uuid::Uuid::new_v4());
        let size = bytes.len() as u64;
        self.store
            .put_bytes(&ObjectKey::new(key.as_str()).unwrap(), bytes.into())
            .await
            .unwrap();
        WorkspaceResult::File { key, size }
    }
}

/// A thread's log. It commits what `advance` returns and assigns row IDs as the database does:
/// counting up and never reused, even after a rollback. Like the harness manager, it hands
/// `advance` every row the session has not seen, its own committed entries included.
#[derive(Default)]
pub(super) struct TestLog {
    pub(super) rows: Vec<LogRow>,
    last: i64,
    /// The last row the session has seen.
    seen: i64,
}

impl TestLog {
    /// Open a session from this log, as the harness manager does after claiming the thread.
    pub(super) async fn open<H: Harness>(
        &mut self,
        harness: &H,
        thread: &ThreadConfiguration,
    ) -> Result<H::Session, ()> {
        self.seen = self.last;
        harness.open(thread, &self.rows).await
    }

    /// Commit a batch and return the IDs of its requests, in order.
    pub(super) fn commit(&mut self, entries: Vec<LogEntry>) -> Vec<EventId> {
        let mut requests = Vec::new();
        if entries.is_empty() {
            // The database records an empty batch as one log row with null data.
            let id = self.allocate();
            self.rows.push(LogRow {
                id,
                entry: LogEntry::Log {
                    event: None,
                    native: None,
                },
            });
        }
        for entry in entries {
            let id = self.allocate();
            if matches!(entry, LogEntry::Request { .. }) {
                requests.push(id);
            }
            self.rows.push(LogRow { id, entry });
        }
        requests
    }

    /// Record the responses `make` builds, and return the rows to hand to `advance`: every row
    /// since the session last saw the log.
    pub(super) fn deliver(&mut self, make: impl Fn() -> Vec<LogEntry>) -> Vec<LogRow> {
        for entry in make() {
            let id = self.allocate();
            self.rows.push(LogRow { id, entry });
        }
        let seen = std::mem::replace(&mut self.seen, self.last);
        self.rows
            .iter()
            .filter(|row| row.id.0 > seen)
            .cloned()
            .collect()
    }

    /// Answer the open requests a turn waits for before it starts, as the workspace would, and
    /// return the rows to hand to `advance`.
    pub(super) fn answer_turn(&mut self) -> Vec<LogRow> {
        let answered: Vec<EventId> = self
            .rows
            .iter()
            .filter_map(|row| match row.entry {
                LogEntry::Response { responds_to, .. } => responds_to,
                _ => None,
            })
            .collect();
        let answers: Vec<LogEntry> = self
            .rows
            .iter()
            .filter(|row| !answered.contains(&row.id))
            .filter_map(|row| match &row.entry {
                LogEntry::Request {
                    request: Request::Workspace(request),
                    native: Value::Null,
                } => match request.tool {
                    WorkspaceTool::Metadata => Some(answer(
                        row.id,
                        workspace_answer(WorkspaceResult::Metadata(metadata())),
                    )),
                    WorkspaceTool::Clock => Some(answer(row.id, clock())),
                    _ => None,
                },
                _ => None,
            })
            .collect();
        assert!(!answers.is_empty(), "no turn request is open");
        self.deliver(|| answers.clone())
    }

    /// Delete `from` and every later row, as a rollback does.
    pub(super) fn rollback(&mut self, from: EventId) {
        self.rows.retain(|row| row.id < from);
    }

    /// The ID the next committed or delivered row gets.
    pub(super) fn next_id(&self) -> EventId {
        EventId(self.last + 1)
    }

    fn allocate(&mut self) -> EventId {
        self.last += 1;
        EventId(self.last)
    }
}

/// Advances `session` with `rows` and returns what the harness logged.
pub(super) async fn step<H: Harness>(
    harness: &H,
    session: &mut H::Session,
    rows: Vec<LogRow>,
) -> Vec<LogEntry> {
    harness.advance(session, rows).await.unwrap().entries
}

pub(super) fn requests(entries: &[LogEntry]) -> Vec<&Request> {
    entries
        .iter()
        .filter_map(|entry| match entry {
            LogEntry::Request { request, .. } => Some(request),
            _ => None,
        })
        .collect()
}

/// The kind of each request among `entries`, by a short name.
pub(super) fn kinds(entries: &[LogEntry]) -> Vec<&'static str> {
    requests(entries)
        .into_iter()
        .map(|request| match request {
            Request::Model { .. } => "model",
            Request::Workspace(WorkspaceRequest {
                tool: WorkspaceTool::Metadata,
                ..
            }) => "metadata",
            Request::Workspace(WorkspaceRequest {
                tool: WorkspaceTool::Clock,
                ..
            }) => "clock",
            Request::Workspace(_) => "workspace",
            Request::Agent(_) => "agent",
            Request::Client(_) => "tool",
        })
        .collect()
}

/// The body of the one model request among `entries`.
pub(super) fn model_body(entries: &[LogEntry]) -> &Value {
    match requests(entries)[..] {
        [Request::Model { body }] => body,
        _ => panic!("expected one model request, got {:?}", kinds(entries)),
    }
}

pub(super) fn events(entries: &[LogEntry]) -> Vec<&super::Event> {
    entries
        .iter()
        .filter_map(|entry| match entry {
            LogEntry::Log { event, .. } => event.as_ref(),
            _ => None,
        })
        .collect()
}

/// The tool events among `entries`.
pub(super) fn tool_events(entries: &[LogEntry]) -> Vec<&super::Event> {
    events(entries)
        .into_iter()
        .filter(|event| {
            matches!(
                event,
                super::Event::ToolStarted { .. } | super::Event::ToolFinished { .. }
            )
        })
        .collect()
}

pub(super) fn thread() -> ThreadConfiguration {
    ThreadConfiguration {
        system_prompt: Some("Answer briefly.".into()),
        tools: vec![ToolDefinition {
            name: "echo".into(),
            description: "Echo the given text.".into(),
            parameters: json!({
                "type": "object",
                "properties": { "text": { "type": "string" } },
                "required": ["text"],
            }),
        }],
        model: "gpt-5.1-codex".into(),
        name: None,
        agent: None,
        reasoning_effort: None,
        depth: 0,
        model_calls: ModelCaller::Client,
    }
}

pub(super) fn metadata() -> WorkspaceMetadata {
    WorkspaceMetadata {
        directory: "/workspace/project".into(),
        git_root: Some("/workspace/project".into()),
        platform: "linux".into(),
    }
}

/// The workspace's answer `result`, measuring no command time.
pub(super) fn workspace_answer(result: WorkspaceResult) -> Response {
    Response::Workspace {
        result,
        command_time: CommandTime {
            step_ms: 0,
            total_ms: 0,
        },
    }
}

/// The workspace's answer to a clock request.
pub(super) fn clock() -> Response {
    workspace_answer(WorkspaceResult::Clock(
        "2026-09-30T12:00:00Z".parse().unwrap(),
    ))
}

pub(super) fn user(text: &str) -> LogEntry {
    LogEntry::Response {
        response: Response::UserMessage {
            text: text.into(),
            idempotency_key: None,
        },
        responds_to: None,
    }
}

pub(super) fn interrupt() -> LogEntry {
    LogEntry::Response {
        response: Response::Interrupt {
            idempotency_key: None,
        },
        responds_to: None,
    }
}

/// A request row the session wrote, with `native` beside it: a call's ID, or `null`.
pub(super) fn request_row(id: i64, native: Value, request: Request) -> LogRow {
    LogRow {
        id: EventId(id),
        entry: LogEntry::Request { request, native },
    }
}

/// A result answering `request`.
pub(super) fn answer(request: EventId, response: Response) -> LogEntry {
    LogEntry::Response {
        response,
        responds_to: Some(request),
    }
}

/// A stream answering with one assistant message.
pub(super) fn text_result(id: &str, text: &str) -> Response {
    let item = json!({
        "type": "message", "id": format!("msg_{id}"), "role": "assistant", "status": "completed",
        "content": [{ "type": "output_text", "text": text, "annotations": [] }],
    });
    stream(
        id,
        vec![item.clone()],
        vec![json!({
            "type": "response.output_text.delta", "item_id": format!("msg_{id}"),
            "output_index": 0, "content_index": 0, "delta": text,
        })],
    )
}

/// A model result made of these output items.
pub(super) fn items_result(id: &str, items: Vec<Value>) -> Response {
    stream(id, items, Vec::new())
}

/// A stream answering with function calls, given as `(call ID, tool, arguments)`.
pub(super) fn call_result(id: &str, calls: &[(&str, &str, Value)]) -> Response {
    let items = calls
        .iter()
        .map(|(call_id, name, arguments)| {
            json!({
                "type": "function_call", "id": format!("fc_{call_id}"), "call_id": call_id,
                "name": name, "arguments": arguments.to_string(), "status": "completed",
            })
        })
        .collect();
    stream(id, items, Vec::new())
}

fn stream(id: &str, items: Vec<Value>, deltas: Vec<Value>) -> Response {
    let mut events = vec![json!({
        "type": "response.created",
        "response": { "id": id, "created_at": 0, "model": "test-model" },
    })];
    for (index, item) in items.iter().enumerate() {
        events.push(
            json!({ "type": "response.output_item.added", "output_index": index, "item": item }),
        );
        if index == 0 {
            events.extend(deltas.iter().cloned());
        }
        events.push(
            json!({ "type": "response.output_item.done", "output_index": index, "item": item }),
        );
    }
    events.push(json!({
        "type": "response.completed",
        "response": {
            "id": id, "created_at": 0, "model": "test-model", "status": "completed",
            "output": items,
            "usage": {
                "input_tokens": 10, "input_tokens_details": { "cached_tokens": 0 },
                "output_tokens": 5, "output_tokens_details": { "reasoning_tokens": 0 },
                "total_tokens": 15,
            },
        },
    }));
    Response::Model { events }
}

/// The repository root, which `bun run setup` builds OpenCode under.
pub(super) fn root() -> &'static Path {
    Path::new(env!("CARGO_MANIFEST_DIR"))
}

/// The OpenCode build manifest, which places the build output in this checkout's `target`.
fn opencode_source() -> Value {
    serde_json::from_str(include_str!("../../third_party/opencode/source.json"))
        .expect("source.json is valid JSON")
}

/// This checkout's OpenCode build output, as `source.json` places it.
fn opencode_output() -> PathBuf {
    root().join(opencode_source()["directory"].as_str().unwrap())
}

/// The thread plugin `bun run build` bundles into this checkout's OpenCode build output.
pub(super) fn thread_plugin() -> PathBuf {
    opencode_output().join("thread.js")
}

/// The patched OpenCode `bun run setup` builds into this checkout's OpenCode build output.
pub(super) fn opencode_binary() -> PathBuf {
    opencode_output().join(opencode_source()["binary"].as_str().unwrap())
}
