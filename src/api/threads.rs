//! Creating and deleting threads, writing user messages and interrupts, a client's work in a
//! thread's workspace, and reading logs.

use std::{collections::HashSet, sync::Arc};

use axum::{
    Json,
    extract::{Path, Query, State, rejection::JsonRejection},
    http::StatusCode,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tracing::instrument;
use utoipa::{IntoParams, ToSchema};

use super::{
    error::{ApiError, ErrorBody},
    files,
};
use crate::{
    database::{
        Append, ClientRequest, Database, EventId, HarnessEndpoint, Keyed, LogRow, ModelCaller,
        NewThread, ThreadId, ThreadMetadata, WorkspaceId,
    },
    file_store::FileStore,
    harness::{
        HarnessType,
        contract::{Request, Response, ToolDefinition},
    },
    tools::{WorkspaceRequest, WorkspaceTool},
};

const MAX_LIMIT: i64 = 1000;

#[derive(Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct CreateThread {
    workspace_id: WorkspaceId,
    harness: HarnessType,
    system_prompt: Option<String>,
    /// The client tools the thread's model may call, which the client answers. Names must be
    /// non-empty and unique.
    tools: Vec<ToolDefinition>,
    metadata: ThreadMetadata,
    /// A retry with the same key gets the thread the first attempt created.
    idempotency_key: Option<String>,
}

#[derive(Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct SendMessage {
    text: String,
    /// Stored with the message so a client can find it in the log; the API doesn't deduplicate.
    idempotency_key: Option<String>,
}

#[derive(Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct Interrupt {
    /// Stored with the interrupt so a client can find it in the log; the API doesn't
    /// deduplicate.
    idempotency_key: Option<String>,
}

#[derive(Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
pub(super) struct LogQuery {
    /// Return rows after this event ID.
    #[serde(default)]
    after: i64,
    /// The most rows to return, from 1 to 1000.
    #[serde(default = "LogQuery::default_limit")]
    #[param(default = 100)]
    limit: i64,
}

#[derive(Serialize, ToSchema)]
pub(super) struct ThreadCreated {
    thread_id: ThreadId,
}

/// The log row a request wrote.
#[derive(Serialize, ToSchema)]
pub(super) struct Written {
    event_id: EventId,
}

#[derive(Serialize, ToSchema)]
pub(super) struct LogPage {
    rows: Vec<LogRow>,
    /// The `after` that reads the rows following these.
    next: EventId,
}

impl LogQuery {
    fn default_limit() -> i64 {
        100
    }
}

/// Create a thread, with no parent, on a workspace that isn't dead.
#[utoipa::path(
    post,
    path = "/threads",
    operation_id = "create_thread",
    request_body = CreateThread,
    responses(
        (status = 201, body = ThreadCreated, description = "Created"),
        (status = 200, body = ThreadCreated, description = "Created earlier with the same idempotency key"),
        (status = 400, body = ErrorBody, description = "The body is malformed"),
        (status = 404, body = ErrorBody, description = "No such workspace"),
        (status = 409, body = ErrorBody, description = "The workspace is dead, or its model consistency can't hold for the thread's model calls"),
    ),
)]
pub(super) async fn create(
    State(database): State<Database>,
    body: Result<Json<CreateThread>, JsonRejection>,
) -> Result<(StatusCode, Json<ThreadCreated>), ApiError> {
    let Json(body) = body?;
    if body.metadata.depth != 0 {
        return Err(ApiError::bad_request(
            "depth is set only for a child the harness started",
        ));
    }
    let mut names = HashSet::new();
    for tool in &body.tools {
        if tool.name.is_empty() || !names.insert(tool.name.as_str()) {
            return Err(ApiError::bad_request(format!(
                "Tool names must be non-empty and unique: {:?}",
                tool.name
            )));
        }
    }
    let Some(workspace) = database.workspace(body.workspace_id).await? else {
        return Err(ApiError::not_found("No such workspace"));
    };
    let consistency = workspace.consistency;
    let proprietary = ModelCaller::Harness {
        endpoint: HarnessEndpoint::Proprietary,
    };
    if body.metadata.model_calls == proprietary && consistency.model && !consistency.workspace {
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            "The workspace's model consistency can't hold for proprietary model calls",
        ));
    }

    let thread = NewThread {
        parent_thread_id: None,
        workspace_id: body.workspace_id,
        harness: body.harness,
        system_prompt: body.system_prompt,
        available_tools: json!(body.tools),
        metadata: body.metadata,
    };
    let (status, id) = match database
        .create_thread(&thread, body.idempotency_key.as_deref())
        .await?
    {
        Some(Keyed::Created(id)) => (StatusCode::CREATED, id),
        Some(Keyed::Existing(id)) => (StatusCode::OK, id),
        None => {
            return Err(ApiError::new(StatusCode::CONFLICT, "The workspace is dead"));
        }
    };

    Ok((status, Json(ThreadCreated { thread_id: id })))
}

/// Delete a thread: mark it dead. Deleting again succeeds.
#[utoipa::path(
    delete,
    path = "/threads/{id}",
    operation_id = "delete_thread",
    params(("id" = ThreadId, Path)),
    responses(
        (status = 204, description = "Deleted"),
        (status = 404, body = ErrorBody, description = "No such thread"),
    ),
)]
pub(super) async fn delete(
    State(database): State<Database>,
    Path(id): Path<ThreadId>,
) -> Result<StatusCode, ApiError> {
    if database.thread(id).await?.is_none() {
        return Err(ApiError::not_found("No such thread"));
    }
    database.mark_thread_dead(id).await?;

    Ok(StatusCode::NO_CONTENT)
}

/// Send a user message, which starts a turn or joins the running one.
#[utoipa::path(
    post,
    path = "/threads/{id}/messages",
    operation_id = "send_message",
    params(("id" = ThreadId, Path)),
    request_body = SendMessage,
    responses(
        (status = 201, body = Written, description = "Appended to the log"),
        (status = 400, body = ErrorBody, description = "The body is malformed"),
        (status = 404, body = ErrorBody, description = "No such thread"),
        (status = 409, body = ErrorBody, description = "The thread is dead"),
    ),
)]
pub(super) async fn send(
    State(database): State<Database>,
    Path(id): Path<ThreadId>,
    body: Result<Json<SendMessage>, JsonRejection>,
) -> Result<(StatusCode, Json<Written>), ApiError> {
    let Json(body) = body?;

    let message = Response::UserMessage {
        text: body.text,
        idempotency_key: body.idempotency_key,
    };

    append(&database, id, message).await
}

/// Interrupt the running turn.
#[utoipa::path(
    post,
    path = "/threads/{id}/interrupt",
    operation_id = "interrupt",
    params(("id" = ThreadId, Path)),
    request_body = Interrupt,
    responses(
        (status = 201, body = Written, description = "Appended to the log"),
        (status = 400, body = ErrorBody, description = "The body is malformed"),
        (status = 404, body = ErrorBody, description = "No such thread"),
        (status = 409, body = ErrorBody, description = "The thread is dead"),
    ),
)]
pub(super) async fn interrupt(
    State(database): State<Database>,
    Path(id): Path<ThreadId>,
    body: Result<Json<Interrupt>, JsonRejection>,
) -> Result<(StatusCode, Json<Written>), ApiError> {
    let Json(body) = body?;

    append(
        &database,
        id,
        Response::Interrupt {
            idempotency_key: body.idempotency_key,
        },
    )
    .await
}

/// Appends a user message or an interrupt, which answers no request.
#[instrument(skip_all, fields(thread = id.0))]
async fn append(
    database: &Database,
    id: ThreadId,
    response: Response,
) -> Result<(StatusCode, Json<Written>), ApiError> {
    if database.thread(id).await?.is_none() {
        return Err(ApiError::not_found("No such thread"));
    }

    match database.append_response(id, None, &json!(response)).await? {
        Append::Appended(event_id) => Ok((StatusCode::CREATED, Json(Written { event_id }))),
        Append::ThreadNotAlive => Err(ApiError::new(StatusCode::CONFLICT, "The thread is dead")),
        Append::NotAnswerable => unreachable!("a response that answers nothing is answerable"),
    }
}

/// Queue a client's `read_file`, `write_file`, `snapshot` or `clock` in the thread's workspace.
///
/// The workspace's answer follows in the log as a response to the returned request. It is
/// refused while the thread's harness is running a step, unless the harness is waiting on one of
/// its client tool calls. `write_file` takes a key from `POST /files`.
#[utoipa::path(
    post,
    path = "/threads/{id}/workspace",
    operation_id = "request_workspace",
    params(("id" = ThreadId, Path)),
    request_body = WorkspaceRequest,
    responses(
        (status = 201, body = Written, description = "Queued as a request in the log"),
        (status = 400, body = ErrorBody, description = "The body is malformed, names another tool, or names a missing file"),
        (status = 404, body = ErrorBody, description = "No such thread"),
        (status = 409, body = ErrorBody, description = "The thread is dead, or its harness is running a step"),
    ),
)]
pub(super) async fn workspace(
    State(database): State<Database>,
    State(file_store): State<Arc<dyn FileStore>>,
    Path(id): Path<ThreadId>,
    body: Result<Json<WorkspaceRequest>, JsonRejection>,
) -> Result<(StatusCode, Json<Written>), ApiError> {
    let Json(request) = body?;
    match &request.tool {
        WorkspaceTool::ReadFile { .. } | WorkspaceTool::Snapshot { .. } | WorkspaceTool::Clock => {}
        WorkspaceTool::WriteFile { key, .. } => {
            let stored = key
                .strip_prefix("files/")
                .ok_or_else(|| ApiError::bad_request("write_file takes a key from POST /files"))
                .and_then(files::key)?;
            if !file_store.exists(&stored).await? {
                return Err(ApiError::bad_request(format!("No file {key}")));
            }
        }
        _ => {
            return Err(ApiError::bad_request(
                "A client may ask only for read_file, write_file, snapshot or clock",
            ));
        }
    }
    if database.thread(id).await?.is_none() {
        return Err(ApiError::not_found("No such thread"));
    }
    let data = serde_json::to_value(Request::Workspace(request)).map_err(anyhow::Error::from)?;
    match database.append_client_request(id, &data).await? {
        ClientRequest::Queued(event_id) => Ok((StatusCode::CREATED, Json(Written { event_id }))),
        ClientRequest::Busy => Err(ApiError::new(
            StatusCode::CONFLICT,
            "The thread's harness is running a step",
        )),
        ClientRequest::ThreadNotAlive => {
            Err(ApiError::new(StatusCode::CONFLICT, "The thread is dead"))
        }
    }
}

/// Read a page of the thread's log. It answers at once, with no rows when none follow `after`.
#[utoipa::path(
    get,
    path = "/threads/{id}/log",
    operation_id = "read_log",
    params(("id" = ThreadId, Path), LogQuery),
    responses(
        (status = 200, body = LogPage, description = "The rows, which may be none"),
        (status = 400, body = ErrorBody, description = "A parameter is out of range"),
        (status = 404, body = ErrorBody, description = "No such thread"),
    ),
)]
pub(super) async fn log(
    State(database): State<Database>,
    Path(id): Path<ThreadId>,
    Query(query): Query<LogQuery>,
) -> Result<Json<LogPage>, ApiError> {
    if query.after < 0 || !(1..=MAX_LIMIT).contains(&query.limit) {
        return Err(ApiError::bad_request(format!(
            "Expected after >= 0 and 1 <= limit <= {MAX_LIMIT}"
        )));
    }

    if database.thread(id).await?.is_none() {
        return Err(ApiError::not_found("No such thread"));
    }

    let rows = database
        .read_log(id, EventId(query.after), query.limit)
        .await?;
    let next = rows.last().map_or(EventId(query.after), |row| row.event_id);

    Ok(Json(LogPage { rows, next }))
}
