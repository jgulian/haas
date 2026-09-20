use crate::{
    database::{Database, ThreadId, ThreadStatus, WorkspaceState},
    harness::{ContentKind, Event, TextUpdate, ThreadOptions, TurnOutcome},
    session::SessionManager,
    tools::{
        FileOffset, ReadFile, ReadFileOptions, Shell, ShellOptions, ToolOutput, WorkspaceOperation,
        WriteFile, WriteFileOptions,
    },
    workspace::WorkspaceManager,
};
use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::post,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{path::PathBuf, sync::Arc, time::Duration};

struct AppState<W: WorkspaceManager + ?Sized> {
    database: Database,
    workspaces: Arc<W>,
    sessions: Arc<SessionManager<Arc<W>>>,
}

enum CallbackAction {
    Passthrough,
    Subagent(SubagentRequest),
    Workspace(WorkspaceOperation),
}

struct SubagentRequest {
    prompt: String,
    system_prompt: Option<String>,
    model: String,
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
        .with_state(Arc::new(AppState {
            database,
            workspaces,
            sessions,
        }))
}

#[derive(Deserialize)]
struct ToolRequest {
    session_id: String,
    #[serde(default)]
    #[serde(rename = "thread_id")]
    native_thread_id: Option<String>,
    message_id: String,
    call_id: String,
    tool: String,
    origin: Origin,
    args: Value,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Origin {
    Local,
    Mcp,
    McpResource,
}

fn failure(status: StatusCode, error: impl std::fmt::Display) -> Response {
    (status, Json(json!({"error": error.to_string()}))).into_response()
}

async fn execute<W: WorkspaceManager + ?Sized>(
    State(state): State<Arc<AppState<W>>>,
    Json(request): Json<ToolRequest>,
) -> Response {
    if request.session_id.is_empty() || request.message_id.is_empty() || request.call_id.is_empty()
    {
        return failure(
            StatusCode::BAD_REQUEST,
            "Session, message, and call IDs are required",
        );
    }

    if !matches!(request.origin, Origin::Local) {
        return failure(
            StatusCode::NOT_IMPLEMENTED,
            "MCP execution is not implemented",
        );
    }

    if !matches!(
        request.tool.as_str(),
        "bash" | "read" | "write" | "todowrite" | "task"
    ) {
        return failure(
            StatusCode::NOT_IMPLEMENTED,
            format!("Unsupported tool: {}", request.tool),
        );
    }

    let tool = match translate(&request.tool, request.args) {
        Ok(tool) => tool,
        Err(error) => return failure(StatusCode::BAD_REQUEST, error),
    };
    let workspace_id = match workspace_id(&state.database, &request.session_id).await {
        Ok(id) => id,
        Err(error) => return failure(StatusCode::BAD_GATEWAY, format!("{error:#}")),
    };

    let result = match tool {
        CallbackAction::Passthrough => Ok(ToolOutput {
            output: String::new(),
            exit_code: None,
        }),
        CallbackAction::Subagent(subagent) => {
            let Some(parent) = request.native_thread_id else {
                return failure(StatusCode::BAD_REQUEST, "Parent thread ID is required");
            };
            run_foreground_subagent(&state, &request.session_id, &parent, subagent).await
        }
        CallbackAction::Workspace(operation) => {
            state.workspaces.execute(&workspace_id, operation).await
        }
    };
    match result {
        Ok(result) => Json(json!({
            "output": result.output,
            "metadata": { "exit_code": result.exit_code },
        }))
        .into_response(),
        Err(error) => failure(StatusCode::BAD_GATEWAY, format!("{error:#}")),
    }
}

async fn run_foreground_subagent<W: WorkspaceManager + ?Sized>(
    state: &AppState<W>,
    session_id: &str,
    parent_native_id: &str,
    request: SubagentRequest,
) -> Result<ToolOutput> {
    let parent_thread_id =
        coordinator_thread_id(&state.database, session_id, parent_native_id).await?;
    let id = state
        .sessions
        .create_child_thread(
            &parent_thread_id,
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
    let mut parts: Vec<(String, String, String)> = Vec::new();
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
                        .position(|(message, part, _)| *message == message_id && *part == part_id)
                        .unwrap_or_else(|| {
                            parts.push((message_id, part_id, String::new()));
                            parts.len() - 1
                        });
                    match update {
                        TextUpdate::Snapshot(text) => parts[index].2 = text,
                        TextUpdate::Delta(text) => parts[index].2.push_str(&text),
                    }
                }
                Event::TurnFinished {
                    outcome: TurnOutcome::Completed,
                    ..
                } => {
                    let answer = parts
                        .last()
                        .map(|(_, _, text)| text.as_str())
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

async fn coordinator_thread_id(
    database: &Database,
    session_id: &str,
    native_thread_id: &str,
) -> Result<ThreadId> {
    let session = database
        .session(session_id)
        .await?
        .context("Session not found")?;

    for thread in session.threads().await? {
        let record = thread.record().await?.context("Thread not found")?;
        if record.harness_thread_id == native_thread_id {
            return Ok(record.id);
        }
    }

    anyhow::bail!("Parent thread not found in session")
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
#[serde(rename_all = "snake_case")]
enum OpenCodeModelRole {
    Large,
    Small,
}

#[derive(Deserialize)]
struct OpenCodeTaskArgs {
    prompt: String,
    system_prompt: Option<String>,
    model: OpenCodeModelRole,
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

fn translate(name: &str, args: Value) -> Result<CallbackAction> {
    Ok(match name {
        "todowrite" => CallbackAction::Passthrough,
        "task" => {
            let args: OpenCodeTaskArgs = serde_json::from_value(args)?;

            CallbackAction::Subagent(SubagentRequest {
                prompt: args.prompt,
                system_prompt: args.system_prompt,
                model: match args.model {
                    OpenCodeModelRole::Large => "large".into(),
                    OpenCodeModelRole::Small => "small".into(),
                },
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
        _ => anyhow::bail!("Unsupported tool: {name}"),
    })
}

async fn workspace_id(database: &Database, session_id: &str) -> Result<String> {
    let session = database
        .session(session_id)
        .await?
        .context("Session not found")?;
    let mut active = false;

    for thread in session.threads().await? {
        if thread.record().await?.context("Thread not found")?.status == ThreadStatus::Active {
            active = true;

            break;
        }
    }

    ensure!(active, "Session has no active threads");
    let workspace = session.workspace().await?.context("Workspace not found")?;

    ensure!(
        workspace
            .record()
            .await?
            .context("Workspace not found")?
            .state
            == WorkspaceState::Live,
        "Workspace is not live"
    );

    Ok(workspace.id().to_owned())
}
