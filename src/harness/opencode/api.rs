use crate::{
    database::{Database, ThreadStatus, WorkspaceState},
    tools::{
        Bash, FileOffset, ReadFile, ToolCall, WriteFile, bash::BashOptions,
        read_file::ReadFileOptions, write_file::WriteFileOptions,
    },
    workspace::manager::WorkspaceManager,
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
}

/// Routes contributed to the application's single HTTP server.
pub fn router<W: WorkspaceManager + ?Sized + 'static>(
    database: Database,
    workspaces: Arc<W>,
) -> Router {
    Router::new()
        .route("/internal/tools", post(execute::<W>))
        .route("/internal/metadata", post(metadata::<W>))
        .with_state(Arc::new(AppState {
            database,
            workspaces,
        }))
}

#[derive(Deserialize)]
struct ToolRequest {
    session_id: String,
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
        "bash" | "read" | "write" | "todowrite"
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

    match state.workspaces.execute(&workspace_id, tool).await {
        Ok(result) => Json(json!({
            "output": result.output,
            "metadata": { "exit_code": result.exit_code },
        }))
        .into_response(),
        Err(error) => failure(StatusCode::BAD_GATEWAY, format!("{error:#}")),
    }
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

fn translate(name: &str, args: Value) -> Result<ToolCall> {
    Ok(match name {
        "todowrite" => ToolCall::Noop,
        "bash" => {
            let args: OpenCodeBashArgs = serde_json::from_value(args)?;

            ToolCall::Bash(Bash {
                command: args.command,
                options: BashOptions {
                    cwd: args.workdir,
                    timeout: args.timeout.map(Duration::from_millis),
                    ..Default::default()
                },
            })
        }
        "read" => {
            let args: OpenCodeReadArgs = serde_json::from_value(args)?;

            ToolCall::ReadFile(ReadFile {
                path: args.file_path,
                options: ReadFileOptions {
                    // OpenCode treats omitted/zero offsets as line 1; our offset is zero-based.
                    offset: FileOffset::Start(args.offset.unwrap_or(1).saturating_sub(1)),
                    limit: args.limit.or(Some(2000)),
                },
            })
        }
        "write" => {
            let args: OpenCodeWriteArgs = serde_json::from_value(args)?;

            ToolCall::WriteFile(WriteFile {
                path: args.file_path,
                content: args.content,
                options: WriteFileOptions {
                    create_parents: true,
                    ..Default::default()
                },
            })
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
