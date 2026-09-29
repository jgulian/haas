use crate::{
    database::{Database, EventRecord, NewEvent, Thread, ThreadId},
    harness::{
        ContentKind, Event, Model, ThreadOptions, ToolInvocationOutcome, ToolInvocationPreparation,
        TurnOutcome, WorkspaceCall,
    },
    session::{ClientTool, ClientToolResult, PendingClientTool, SessionManager},
    tools::{
        FileOffset, ReadFile, ReadFileOptions, Shell, ShellOptions, ToolOutput, WorkspaceOperation,
        WriteFile, WriteFileOptions,
    },
    workspace::{WorkspaceHint, WorkspaceManager, WorkspaceMetadata, WorkspaceRequest},
};
use anyhow::{Context, Result, anyhow, ensure};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::post,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::oneshot;

use super::decoder::{self, Decoder};

/// Decoders are rebuilt from the log on first use, so this map is a restart-safe cache.
type Decoders = Arc<Mutex<HashMap<ThreadId, Decoder>>>;

struct AppState<W: WorkspaceManager + ?Sized> {
    database: Database,
    workspaces: Arc<W>,
    sessions: Arc<SessionManager<Arc<W>>>,
    decoders: Decoders,
}

enum CallbackAction {
    Harness,
    Subagent(SubagentRequest),
    Workspace(WorkspaceOperation),
    Client(PendingClientTool),
}

#[derive(Serialize)]
#[serde(tag = "disposition", rename_all = "snake_case")]
enum CallbackResponse {
    Handled { result: CallbackResult },
    Passthrough,
}

#[derive(Serialize)]
struct CallbackResult {
    output: String,
    metadata: CallbackMetadata,
}

#[derive(Serialize)]
struct CallbackMetadata {
    exit_code: Option<i32>,
}

/// Subagent text accumulated per part; the answer is the most recently started part.
struct TextPart {
    message_id: String,
    part_id: String,
    text: String,
}

struct SubagentRequest {
    prompt: String,
    system_prompt: Option<String>,
    model: Model,
}

/// Routes contributed to the application's single HTTP server.
pub fn router<W: WorkspaceManager + ?Sized + 'static>(
    database: Database,
    workspaces: Arc<W>,
    sessions: Arc<SessionManager<Arc<W>>>,
) -> Router {
    Router::new()
        .route("/internal/tools", post(execute::<W>))
        .route("/internal/metadata", post(metadata::<W>))
        .route(
            "/internal/events",
            post(receive_event::<W>).layer(DefaultBodyLimit::max(16 * 1024 * 1024)),
        )
        .with_state(Arc::new(AppState {
            database,
            workspaces,
            sessions,
            decoders: Decoders::default(),
        }))
}

async fn receive_event<W: WorkspaceManager + ?Sized + 'static>(
    State(state): State<Arc<AppState<W>>>,
    Json(request): Json<EventRequest>,
) -> Response {
    let event = request.event;
    if request.session_id.is_empty() || request.native_thread_id.is_empty() {
        return failure(
            StatusCode::BAD_REQUEST,
            "Session and thread IDs are required",
        );
    }
    if !event["type"].is_string() || !event["properties"].is_object() {
        return failure(StatusCode::BAD_REQUEST, "Invalid OpenCode event");
    }
    if decoder::session_id(&event) != Some(request.native_thread_id.as_str()) {
        return failure(
            StatusCode::BAD_REQUEST,
            "Event thread ID does not match callback",
        );
    }
    let thread = match coordinator_thread(
        &state.database,
        &request.session_id,
        &request.native_thread_id,
    )
    .await
    {
        Ok(thread) => thread,
        Err(error) => return failure(StatusCode::BAD_GATEWAY, format!("{error:#}")),
    };
    // Once admitted, the event and the residency hints it implies survive a dropped request.
    let recorded = tokio::spawn(record_event(state, thread, request.session_id, event))
        .await
        .map_err(anyhow::Error::from)
        .and_then(|result| result);
    match recorded {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(error) => failure(StatusCode::BAD_GATEWAY, format!("{error:#}")),
    }
}

/// Persists one native event, then hints each turn transition it recorded, in log order.
async fn record_event<W: WorkspaceManager + ?Sized>(
    state: Arc<AppState<W>>,
    thread: Thread,
    session_id: String,
    event: Value,
) -> Result<()> {
    let appended = ingest(&state.decoders, &thread, event)
        .await
        .context("Persist OpenCode event")?;
    if appended
        .iter()
        .any(|record| matches!(record.event, Some(Event::ThreadStopped)))
    {
        state.decoders.lock().unwrap().remove(thread.id());
    }
    let hints: Vec<_> = appended
        .iter()
        .filter_map(|record| match record.event {
            Some(Event::TurnStarted) => Some(WorkspaceHint::TurnStarted),
            Some(Event::TurnFinished { .. }) => Some(WorkspaceHint::TurnFinished),
            _ => None,
        })
        .collect();
    if hints.is_empty() {
        return Ok(());
    }

    let workspace_id = workspace_id(&state.database, &session_id).await?;
    for hint in hints {
        state
            .workspaces
            .hint(&workspace_id, hint)
            .await
            .context("Update workspace residency")?;
    }
    Ok(())
}

#[derive(Deserialize)]
struct EventRequest {
    session_id: String,
    #[serde(rename = "thread_id")]
    native_thread_id: String,
    event: Value,
}

/// Decodes and appends one native event; the plugin delivers events one at a time, so ingests never overlap.
async fn ingest(decoders: &Decoders, thread: &Thread, native: Value) -> Result<Vec<EventRecord>> {
    let mut decoder = decoders
        .lock()
        .unwrap()
        .remove(thread.id())
        .unwrap_or_default();
    decoder.catch_up(&thread.events(decoder.cursor(), usize::MAX).await?);
    let appended = thread.append_events(decoder.log_rows(native)).await?;
    decoders
        .lock()
        .unwrap()
        .insert(thread.id().to_owned(), decoder);

    Ok(appended)
}

#[derive(Serialize, Deserialize)]
struct ToolRequest {
    session_id: String,
    #[serde(rename = "thread_id")]
    native_thread_id: String,
    message_id: String,
    call_id: String,
    tool: String,
    origin: Value,
    args: Value,
    original_args: Option<Value>,
}

fn failure(status: StatusCode, error: impl std::fmt::Display) -> Response {
    (status, Json(json!({"error": error.to_string()}))).into_response()
}

async fn execute<W: WorkspaceManager + ?Sized + 'static>(
    State(state): State<Arc<AppState<W>>>,
    Json(request): Json<ToolRequest>,
) -> Response {
    if request.session_id.is_empty()
        || request.native_thread_id.is_empty()
        || request.message_id.is_empty()
        || request.call_id.is_empty()
        || request.tool.is_empty()
    {
        return failure(
            StatusCode::BAD_REQUEST,
            "Session, thread, message, call and tool IDs are required",
        );
    }
    let thread = match coordinator_thread(
        &state.database,
        &request.session_id,
        &request.native_thread_id,
    )
    .await
    {
        Ok(thread) => thread,
        Err(error) => return failure(StatusCode::BAD_GATEWAY, format!("{error:#}")),
    };
    // Once admitted, callback recording and completion survive a dropped HTTP request.
    // Only a client tool call, which would otherwise wait forever, ends when it is dropped.
    let (_attached, detached) = oneshot::channel();
    match tokio::spawn(async move { execute_recorded(state, thread, request, detached).await })
        .await
    {
        Ok(response) => response,
        Err(error) => failure(StatusCode::BAD_GATEWAY, error),
    }
}

async fn execute_recorded<W: WorkspaceManager + ?Sized + 'static>(
    state: Arc<AppState<W>>,
    thread: Thread,
    request: ToolRequest,
    detached: oneshot::Receiver<()>,
) -> Response {
    let (action, workspace_id) = match prepare(&state, &thread, &request).await {
        Ok(prepared) => prepared,
        Err((status, error)) => {
            let outcome = ToolInvocationOutcome::Failed {
                http_status: status.as_u16(),
                error: error.clone(),
            };
            let rejected = vec![requested(&request, None), finished(&request, outcome, None)];
            return match thread.append_events(rejected).await {
                Ok(_) => failure(status, error),
                Err(record) => failure(
                    StatusCode::BAD_GATEWAY,
                    format!("Record tool invocation: {record:#}"),
                ),
            };
        }
    };
    let preparation = preparation(&action, &request);
    let invocation_id = match thread
        .append_events(vec![requested(&request, Some(preparation))])
        .await
    {
        Ok(records) => format!("{}/{}", thread.id(), records[0].cursor),
        Err(error) => {
            return failure(
                StatusCode::BAD_GATEWAY,
                format!("Record tool invocation: {error:#}"),
            );
        }
    };
    let on_workspace = matches!(action, CallbackAction::Workspace(_));

    let result = dispatch(
        &state,
        &request,
        action,
        &workspace_id,
        &invocation_id,
        detached,
    )
    .await
    .and_then(|response| {
        serde_json::to_value(response).map_err(|error| (StatusCode::BAD_GATEWAY, error.to_string()))
    });
    let outcome = match &result {
        Ok(response) => ToolInvocationOutcome::Completed {
            response: response.clone(),
        },
        Err((status, error)) => ToolInvocationOutcome::Failed {
            http_status: status.as_u16(),
            error: error.clone(),
        },
    };
    let recorded = async {
        let workspace_call = if on_workspace {
            state
                .database
                .workspace_call(&workspace_id, &invocation_id)
                .await?
        } else {
            None
        };
        thread
            .append_events(vec![finished(&request, outcome, workspace_call)])
            .await
    }
    .await;
    if let Err(error) = recorded {
        let message = match &result {
            Err((_, primary)) => format!("{primary}; recording failure also failed: {error:#}"),
            Ok(_) => format!("Record tool completion: {error:#}"),
        };
        return failure(StatusCode::BAD_GATEWAY, message);
    }

    match result {
        Ok(response) => Json(response).into_response(),
        Err((status, error)) => failure(status, error),
    }
}

fn requested(request: &ToolRequest, preparation: Option<ToolInvocationPreparation>) -> NewEvent {
    NewEvent {
        event: Some(Event::ToolRequested {
            call_id: request.call_id.clone(),
            message_id: request.message_id.clone(),
            tool: request.tool.clone(),
            origin: request.origin.clone(),
            args: request
                .original_args
                .clone()
                .unwrap_or_else(|| request.args.clone()),
            preparation,
        }),
        native: None,
    }
}

fn finished(
    request: &ToolRequest,
    outcome: ToolInvocationOutcome,
    workspace_call: Option<WorkspaceCall>,
) -> NewEvent {
    NewEvent {
        event: Some(Event::ToolFinished {
            call_id: request.call_id.clone(),
            outcome,
            workspace_call,
        }),
        native: None,
    }
}

fn preparation(action: &CallbackAction, request: &ToolRequest) -> ToolInvocationPreparation {
    match action {
        CallbackAction::Workspace(operation) => ToolInvocationPreparation::Workspace {
            operation: operation.clone(),
        },
        CallbackAction::Subagent(_) => ToolInvocationPreparation::Subagent,
        CallbackAction::Harness => ToolInvocationPreparation::Harness {
            metadata: json!(request),
        },
        CallbackAction::Client(_) => ToolInvocationPreparation::Client,
    }
}

async fn prepare<W: WorkspaceManager + ?Sized + 'static>(
    state: &AppState<W>,
    thread: &Thread,
    request: &ToolRequest,
) -> Result<(CallbackAction, String), (StatusCode, String)> {
    match request.origin["type"].as_str() {
        Some("local") => {}
        Some("client") => return prepare_client(state, thread, request).await,
        Some("mcp" | "mcp_resource") => {
            return Err((
                StatusCode::NOT_IMPLEMENTED,
                "MCP execution is not implemented".into(),
            ));
        }
        _ => return Err((StatusCode::BAD_REQUEST, "Unknown tool origin".into())),
    }
    let action = translate(&request.tool, request.args.clone()).map_err(|error| match error {
        TranslateError::Unsupported(tool) => (
            StatusCode::NOT_IMPLEMENTED,
            format!("Unsupported tool: {tool}"),
        ),
        TranslateError::Invalid(error) => (StatusCode::BAD_REQUEST, error.to_string()),
    })?;
    let workspace_id = workspace_id(&state.database, &request.session_id)
        .await
        .map_err(|error| (StatusCode::BAD_GATEWAY, format!("{error:#}")))?;
    Ok((action, workspace_id))
}

/// Prepares a call the client answers. The call is registered before its `ToolRequested`
/// event is recorded, so an answer that arrives right after the announcement is kept.
///
/// # Errors
///
/// 409 when OpenCode reuses a pending call ID; 502 when the session is missing or closed.
async fn prepare_client<W: WorkspaceManager + ?Sized + 'static>(
    state: &AppState<W>,
    thread: &Thread,
    request: &ToolRequest,
) -> Result<(CallbackAction, String), (StatusCode, String)> {
    let workspace_id = workspace_id(&state.database, &request.session_id)
        .await
        .map_err(|error| (StatusCode::BAD_GATEWAY, format!("{error:#}")))?;
    let pending = state
        .sessions
        .expect_client_tool(thread.id(), &request.call_id)
        .map_err(|error| (StatusCode::CONFLICT, format!("{error:#}")))?;

    Ok((CallbackAction::Client(pending), workspace_id))
}

async fn dispatch<W: WorkspaceManager + ?Sized + 'static>(
    state: &AppState<W>,
    request: &ToolRequest,
    action: CallbackAction,
    workspace_id: &str,
    invocation_id: &str,
    detached: oneshot::Receiver<()>,
) -> Result<CallbackResponse, (StatusCode, String)> {
    let result = match action {
        CallbackAction::Harness => return Ok(CallbackResponse::Passthrough),
        CallbackAction::Client(pending) => tokio::select! {
            result = pending.result() => match result {
                Ok(ClientToolResult::Output(output)) => Ok(ToolOutput {
                    output,
                    exit_code: None,
                }),
                Ok(ClientToolResult::Error(error)) => Err(anyhow!("Client tool failed: {error}")),
                Err(error) => Err(error),
            },
            _ = detached => Err(anyhow!("OpenCode abandoned the client tool call")),
        },
        CallbackAction::Subagent(subagent) => {
            run_foreground_subagent(
                state,
                &request.session_id,
                &request.native_thread_id,
                subagent,
            )
            .await
        }
        CallbackAction::Workspace(operation) => {
            state
                .workspaces
                .execute(
                    workspace_id,
                    WorkspaceRequest {
                        operation,
                        invocation_id: invocation_id.to_owned(),
                    },
                )
                .await
        }
    }
    .map_err(|error| (StatusCode::BAD_GATEWAY, format!("{error:#}")))?;
    Ok(CallbackResponse::Handled {
        result: CallbackResult {
            output: result.output,
            metadata: CallbackMetadata {
                exit_code: result.exit_code,
            },
        },
    })
}

async fn run_foreground_subagent<W: WorkspaceManager + ?Sized + 'static>(
    state: &AppState<W>,
    session_id: &str,
    parent_native_id: &str,
    request: SubagentRequest,
) -> Result<ToolOutput> {
    let parent = coordinator_thread(&state.database, session_id, parent_native_id).await?;
    let id = state
        .sessions
        .create_child_thread(
            parent.id(),
            ThreadOptions {
                system_prompt: request.system_prompt,
                model: Some(request.model),
            },
        )
        .await?;
    let mut events = state.sessions.listen(&id, 0).await?;
    state.sessions.send(&id, &request.prompt).await?;

    // This adapter implements OpenCode's foreground `task` tool. The session layer only
    // provides child-thread lifecycle primitives, so other adapters can choose a different
    // completion policy without acquiring an OpenCode-shaped API.
    let mut parts: Vec<TextPart> = Vec::new();
    while let Some(batch) = events.recv().await {
        for event in batch?.events {
            match event {
                Event::ContentUpdated {
                    message_id,
                    part_id,
                    kind: ContentKind::Text,
                    text,
                } => match parts
                    .iter_mut()
                    .find(|part| part.message_id == message_id && part.part_id == part_id)
                {
                    Some(part) => part.text = text,
                    None => parts.push(TextPart {
                        message_id,
                        part_id,
                        text,
                    }),
                },
                Event::TurnFinished {
                    outcome: TurnOutcome::Completed,
                    ..
                } => {
                    let answer = parts
                        .last()
                        .map(|part| part.text.as_str())
                        .unwrap_or_default();
                    return Ok(ToolOutput {
                        output: format!("task_id: {id}\n\n<task_result>\n{answer}\n</task_result>"),
                        exit_code: None,
                    });
                }
                Event::TurnFinished { outcome, .. } => {
                    anyhow::bail!("Subagent {id} failed: {outcome:?}")
                }
                _ => {}
            }
        }
    }

    anyhow::bail!("Subagent {id} event stream ended before completion")
}

async fn coordinator_thread(
    database: &Database,
    session_id: &str,
    native_thread_id: &str,
) -> Result<Thread> {
    let session = database
        .session(session_id)
        .await?
        .context("Session not found")?;

    session
        .threads()
        .await?
        .into_iter()
        .find(|thread| thread.record().harness_thread_id == native_thread_id)
        .context("Parent thread not found in session")
}

#[derive(Deserialize)]
struct MetadataRequest {
    session_id: String,
    #[serde(rename = "thread_id")]
    native_thread_id: String,
}

/// What OpenCode needs to know about one native thread's session.
#[derive(Serialize)]
struct SessionMetadata {
    environment: WorkspaceMetadata,
    tools: Vec<ClientTool>,
}

/// Serves `/internal/metadata`: the workspace environment for OpenCode's system prompt and
/// the client tools for one native thread. Only the root thread's events reach the client,
/// so subagent threads get no client tools.
///
/// Tool parameters stay JSON schema strings, as the client declared them.
///
/// # Errors
///
/// 502 when the session is missing or closed, the thread is not in it, or the workspace
/// cannot report its environment.
async fn metadata<W: WorkspaceManager + ?Sized>(
    State(state): State<Arc<AppState<W>>>,
    Json(request): Json<MetadataRequest>,
) -> Response {
    let described = async {
        let session = state
            .database
            .session(&request.session_id)
            .await?
            .context("Session not found")?;
        let record = session.record();
        ensure!(!record.closed, "Session is closed");
        let thread = session
            .threads()
            .await?
            .into_iter()
            .find(|thread| thread.record().harness_thread_id == request.native_thread_id)
            .context("Thread not found in session")?;

        let tools = if thread.record().parent_thread_id.is_some() {
            Vec::new()
        } else {
            record.tools.clone()
        };
        let environment = state.workspaces.metadata(&record.workspace_id).await?;

        Ok(SessionMetadata { environment, tools })
    }
    .await;

    match described {
        Ok(metadata) => Json(metadata).into_response(),
        Err(error) => failure(StatusCode::BAD_GATEWAY, format!("{error:#}")),
    }
}

#[derive(Deserialize)]
struct OpenCodeTaskArgs {
    prompt: String,
    system_prompt: Option<String>,
    model: String,
}

#[derive(Deserialize)]
struct OpenCodeBashArgs {
    command: String,
    workdir: Option<PathBuf>,
    timeout: Option<u64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct OpenCodeReadArgs {
    file_path: PathBuf,
    offset: Option<usize>,
    limit: Option<usize>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct OpenCodeWriteArgs {
    file_path: PathBuf,
    content: String,
}

/// Distinguishes an unrecognized tool name (501) from bad arguments for a known one (400).
enum TranslateError {
    Unsupported(String),
    Invalid(anyhow::Error),
}

impl From<serde_json::Error> for TranslateError {
    fn from(error: serde_json::Error) -> Self {
        TranslateError::Invalid(error.into())
    }
}

impl From<anyhow::Error> for TranslateError {
    fn from(error: anyhow::Error) -> Self {
        TranslateError::Invalid(error)
    }
}

/// The single allow-list of tools this callback handles.
fn translate(name: &str, args: Value) -> Result<CallbackAction, TranslateError> {
    Ok(match name {
        "todowrite" => CallbackAction::Harness,
        "task" => {
            let args: OpenCodeTaskArgs = serde_json::from_value(args)?;
            let model: Model = args.model.parse()?;

            CallbackAction::Subagent(SubagentRequest {
                prompt: args.prompt,
                system_prompt: args.system_prompt,
                model,
            })
        }
        "bash" => {
            let args: OpenCodeBashArgs = serde_json::from_value(args)?;

            CallbackAction::Workspace(WorkspaceOperation::Shell(Shell {
                command: args.command,
                options: ShellOptions {
                    cwd: args.workdir,
                    timeout: args.timeout.map(Duration::from_millis),
                    ..Default::default()
                },
            }))
        }
        "read" => {
            let args: OpenCodeReadArgs = serde_json::from_value(args)?;

            CallbackAction::Workspace(WorkspaceOperation::ReadFile(ReadFile {
                path: args.file_path,
                options: ReadFileOptions {
                    // OpenCode treats omitted/zero offsets as line 1; our offset is zero-based.
                    offset: FileOffset::Start(args.offset.unwrap_or(1).saturating_sub(1)),
                    limit: args.limit.or(Some(2000)),
                },
            }))
        }
        "write" => {
            let args: OpenCodeWriteArgs = serde_json::from_value(args)?;

            CallbackAction::Workspace(WorkspaceOperation::WriteFile(WriteFile {
                path: args.file_path,
                content: args.content,
                options: WriteFileOptions {
                    create_parents: true,
                    ..Default::default()
                },
            }))
        }
        _ => return Err(TranslateError::Unsupported(name.to_owned())),
    })
}

async fn workspace_id(database: &Database, session_id: &str) -> Result<String> {
    let session = database
        .session(session_id)
        .await?
        .context("Session not found")?;
    let record = session.record();
    ensure!(!record.closed, "Session is closed");

    Ok(record.workspace_id.clone())
}
