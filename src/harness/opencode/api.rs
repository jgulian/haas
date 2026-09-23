use crate::{
    database::{
        Database, EventRecord, Thread, ToolInvocationInput, ToolInvocationOutcome,
        ToolInvocationPreparation, ToolInvocationRecord, ToolInvocationStart,
    },
    harness::{ContentKind, Event, Model, TextUpdate, ThreadOptions, TurnOutcome},
    session::SessionManager,
    tools::{
        FileOffset, ReadFile, ReadFileOptions, Shell, ShellOptions, ToolOutput, WorkspaceOperation,
        WriteFile, WriteFileOptions,
    },
    workspace::{WorkspaceHint, WorkspaceManager, WorkspaceRequest},
};
use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::post,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{path::PathBuf, sync::Arc, time::Duration};

use super::decoder;

struct AppState<W: WorkspaceManager + ?Sized> {
    database: Database,
    workspaces: Arc<W>,
    sessions: Arc<SessionManager<Arc<W>>>,
}

enum CallbackAction {
    Harness,
    Subagent(SubagentRequest),
    Workspace(WorkspaceOperation),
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
    let history = match thread.events(0, usize::MAX).await {
        Ok(history) => history,
        Err(error) => return failure(StatusCode::BAD_GATEWAY, format!("{error:#}")),
    };
    if let Err(error) = thread.append_events(vec![event.clone()]).await {
        return failure(
            StatusCode::BAD_GATEWAY,
            format!("Persist OpenCode event: {error:#}"),
        );
    }
    let turn_finished = ends_turn(&history, &request.native_thread_id, &event);
    if turn_finished {
        let workspace_id = match workspace_id(&state.database, &request.session_id).await {
            Ok(id) => id,
            Err(error) => return failure(StatusCode::BAD_GATEWAY, format!("{error:#}")),
        };
        let workspaces = state.workspaces.clone();
        let finished = tokio::spawn(async move {
            workspaces
                .hint(&workspace_id, WorkspaceHint::TurnFinished)
                .await
        })
        .await
        .map_err(anyhow::Error::from)
        .and_then(|result| result);
        if let Err(error) = finished {
            return failure(
                StatusCode::BAD_GATEWAY,
                format!("Finish workspace turn: {error:#}"),
            );
        }
    }
    StatusCode::NO_CONTENT.into_response()
}

#[derive(Deserialize)]
struct EventRequest {
    session_id: String,
    #[serde(rename = "thread_id")]
    native_thread_id: String,
    event: Value,
}

fn ends_turn(history: &[EventRecord], native_thread_id: &str, event: &Value) -> bool {
    let mut decoder = decoder::decoder(native_thread_id);

    for record in history {
        let _ = decoder.decode(&record.data);
    }

    decoder
        .decode(event)
        .unwrap_or_default()
        .iter()
        .any(|event| matches!(event, Event::TurnFinished { .. }))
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
    match tokio::spawn(async move { execute_recorded(state, thread, request).await }).await {
        Ok(response) => response,
        Err(error) => failure(StatusCode::BAD_GATEWAY, error),
    }
}

async fn execute_recorded<W: WorkspaceManager + ?Sized + 'static>(
    state: Arc<AppState<W>>,
    thread: Thread,
    request: ToolRequest,
) -> Response {
    let (action, workspace_id) = match prepare(&state, &request).await {
        Ok(prepared) => prepared,
        Err((status, error)) => {
            let rejected = ToolInvocationStart::Rejected {
                http_status: status.as_u16(),
                error: error.clone(),
            };
            return match record_start(&thread, &request, rejected).await {
                Ok(_) => failure(status, error),
                Err(response) => response,
            };
        }
    };
    let prepared = ToolInvocationStart::Prepared(preparation(&action, &request));
    let invocation = match record_start(&thread, &request, prepared).await {
        Ok(invocation) => invocation,
        Err(response) => return response,
    };

    let result = dispatch(&state, request, action, &workspace_id, &invocation.id)
        .await
        .and_then(|response| {
            serde_json::to_value(response)
                .map_err(|error| (StatusCode::BAD_GATEWAY, error.to_string()))
        });
    if let Err(response) = record_finish(&state.database, &invocation.id, &result).await {
        return response;
    }

    match result {
        Ok(response) => Json(response).into_response(),
        Err((status, error)) => failure(status, error),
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
    }
}

async fn record_start(
    thread: &Thread,
    request: &ToolRequest,
    start: ToolInvocationStart,
) -> Result<ToolInvocationRecord, Response> {
    thread
        .insert_tool_invocation(
            ToolInvocationInput {
                call_id: request.call_id.clone(),
                message_id: request.message_id.clone(),
                tool: request.tool.clone(),
                origin: request.origin.clone(),
                args: request
                    .original_args
                    .clone()
                    .unwrap_or_else(|| request.args.clone()),
            },
            start,
        )
        .await
        .map_err(|error| {
            failure(
                StatusCode::BAD_GATEWAY,
                format!("Record tool invocation: {error:#}"),
            )
        })
}

async fn record_finish(
    database: &Database,
    invocation_id: &str,
    result: &Result<Value, (StatusCode, String)>,
) -> Result<(), Response> {
    let outcome = match result {
        Ok(response) => ToolInvocationOutcome::Completed {
            response: response.clone(),
        },
        Err((status, error)) => ToolInvocationOutcome::Failed {
            http_status: status.as_u16(),
            error: error.clone(),
        },
    };
    database
        .finish_tool_invocation(invocation_id, outcome)
        .await
        .map_err(|error| {
            let message = match result {
                Err((_, primary)) => format!("{primary}; recording failure also failed: {error:#}"),
                Ok(_) => format!("Record tool completion: {error:#}"),
            };
            failure(StatusCode::BAD_GATEWAY, message)
        })
}

async fn prepare<W: WorkspaceManager + ?Sized>(
    state: &AppState<W>,
    request: &ToolRequest,
) -> Result<(CallbackAction, String), (StatusCode, String)> {
    match request.origin["type"].as_str() {
        Some("local") => {}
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

async fn dispatch<W: WorkspaceManager + ?Sized + 'static>(
    state: &AppState<W>,
    request: ToolRequest,
    action: CallbackAction,
    workspace_id: &str,
    invocation_id: &str,
) -> Result<CallbackResponse, (StatusCode, String)> {
    let result = match action {
        CallbackAction::Harness => return Ok(CallbackResponse::Passthrough),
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
                    update,
                } => {
                    let index = parts
                        .iter()
                        .position(|part| part.message_id == message_id && part.part_id == part_id)
                        .unwrap_or_else(|| {
                            parts.push(TextPart {
                                message_id,
                                part_id,
                                text: String::new(),
                            });
                            parts.len() - 1
                        });
                    let text = &mut parts[index].text;
                    match update {
                        TextUpdate::Snapshot(snapshot) => *text = snapshot,
                        TextUpdate::Delta(delta) => text.push_str(&delta),
                    }
                }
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
}

async fn metadata<W: WorkspaceManager + ?Sized>(
    State(state): State<Arc<AppState<W>>>,
    Json(request): Json<MetadataRequest>,
) -> Response {
    let workspace_id = match workspace_id(&state.database, &request.session_id).await {
        Ok(id) => id,
        Err(error) => return failure(StatusCode::BAD_GATEWAY, format!("{error:#}")),
    };

    match state.workspaces.metadata(&workspace_id).await {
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
