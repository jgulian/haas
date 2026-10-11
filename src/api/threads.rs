//! Creating and deleting threads, writing user messages and interrupts, a client's work in a
//! thread's workspace, and reading logs.

use std::{collections::HashSet, time::Duration};

use axum::{
    Json,
    extract::{Path, Query, State, rejection::JsonRejection},
    http::StatusCode,
};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::time::{Instant, sleep};

use super::{error::ApiError, files};
use crate::{
    database::{
        Append, ClientRequest, EventId, Keyed, NewThread, ThreadId, ThreadMetadata, WorkspaceId,
    },
    harness::{
        HarnessType,
        contract::{Request, Response, ToolDefinition},
    },
    service::Shared,
    timing::{LOG_MAX_WAIT_MS, POLL_INTERVAL},
    tools::{WorkspaceRequest, WorkspaceTool},
};

const MAX_LIMIT: i64 = 1000;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct CreateThread {
    workspace_id: WorkspaceId,
    harness: HarnessType,
    system_prompt: Option<String>,
    tools: Vec<ToolDefinition>,
    metadata: ThreadMetadata,
    idempotency_key: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SendMessage {
    text: String,
    idempotency_key: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Interrupt {
    idempotency_key: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct LogQuery {
    #[serde(default)]
    after: i64,
    #[serde(default = "LogQuery::default_limit")]
    limit: i64,
    #[serde(default)]
    wait_ms: u64,
}

impl LogQuery {
    fn default_limit() -> i64 {
        100
    }
}

/// `POST /threads`: a thread with no parent on a workspace that isn't dead.
pub(super) async fn create(
    State(shared): State<Shared>,
    body: Result<Json<CreateThread>, JsonRejection>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let Json(body) = body?;
    if body.metadata.forked_through.is_some() {
        return Err(ApiError::bad_request(
            "forked_through is set only by a spawn",
        ));
    }
    if body.metadata.depth != 0 {
        return Err(ApiError::bad_request("depth is set only by a spawn"));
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
    if shared
        .database
        .workspace(body.workspace_id)
        .await?
        .is_none()
    {
        return Err(ApiError::not_found("No such workspace"));
    }

    let thread = NewThread {
        parent_thread_id: None,
        workspace_id: body.workspace_id,
        harness: body.harness,
        system_prompt: body.system_prompt,
        available_tools: json!(body.tools),
        metadata: body.metadata,
    };
    let (status, id) = match shared
        .database
        .create_thread(&thread, body.idempotency_key.as_deref())
        .await?
    {
        Some(Keyed::Created(id)) => (StatusCode::CREATED, id),
        Some(Keyed::Existing(id)) => (StatusCode::OK, id),
        None => {
            return Err(ApiError::new(StatusCode::CONFLICT, "The workspace is dead"));
        }
    };

    Ok((status, Json(json!({ "thread_id": id }))))
}

/// `DELETE /threads/{id}`: marks the thread dead.
pub(super) async fn delete(
    State(shared): State<Shared>,
    Path(id): Path<ThreadId>,
) -> Result<StatusCode, ApiError> {
    if shared.database.thread(id).await?.is_none() {
        return Err(ApiError::not_found("No such thread"));
    }
    shared.database.mark_thread_dead(id).await?;

    Ok(StatusCode::NO_CONTENT)
}

/// `POST /threads/{id}/messages`.
pub(super) async fn send(
    State(shared): State<Shared>,
    Path(id): Path<ThreadId>,
    body: Result<Json<SendMessage>, JsonRejection>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let Json(body) = body?;

    let message = Response::UserMessage {
        text: body.text,
        idempotency_key: body.idempotency_key,
    };

    append(&shared, id, message).await
}

/// `POST /threads/{id}/interrupt`.
pub(super) async fn interrupt(
    State(shared): State<Shared>,
    Path(id): Path<ThreadId>,
    body: Result<Json<Interrupt>, JsonRejection>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let Json(body) = body?;

    append(
        &shared,
        id,
        Response::Interrupt {
            idempotency_key: body.idempotency_key,
        },
    )
    .await
}

/// Appends a user message or an interrupt, which answers no request.
async fn append(
    shared: &Shared,
    id: ThreadId,
    response: Response,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    if shared.database.thread(id).await?.is_none() {
        return Err(ApiError::not_found("No such thread"));
    }

    match shared
        .database
        .append_response(id, None, &json!(response))
        .await?
    {
        Append::Appended(event) => Ok((StatusCode::CREATED, Json(json!({ "event_id": event })))),
        Append::ThreadNotAlive => Err(ApiError::new(StatusCode::CONFLICT, "The thread is dead")),
        Append::NotAnswerable => unreachable!("a response that answers nothing is answerable"),
    }
}

/// `POST /threads/{id}/workspace`: queues a client's `read_file`, `write_file`, `snapshot` or
/// `clock` in the thread's workspace and answers with the request's event ID. The workspace's answer
/// follows in the log as a response to it. It is refused while the thread's harness is
/// running a step, unless the harness is waiting on one of its client tool calls.
pub(super) async fn workspace(
    State(shared): State<Shared>,
    Path(id): Path<ThreadId>,
    body: Result<Json<WorkspaceRequest>, JsonRejection>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let Json(request) = body?;
    match &request.tool {
        WorkspaceTool::ReadFile { .. } | WorkspaceTool::Snapshot { .. } | WorkspaceTool::Clock => {}
        WorkspaceTool::WriteFile { key, .. } => {
            let stored = key
                .strip_prefix("files/")
                .ok_or_else(|| ApiError::bad_request("write_file takes a key from POST /files"))
                .and_then(files::key)?;
            if !shared.file_store.exists(&stored).await? {
                return Err(ApiError::bad_request(format!("No file {key}")));
            }
        }
        _ => {
            return Err(ApiError::bad_request(
                "A client may ask only for read_file, write_file, snapshot or clock",
            ));
        }
    }
    if shared.database.thread(id).await?.is_none() {
        return Err(ApiError::not_found("No such thread"));
    }
    let data = serde_json::to_value(Request::Workspace(request)).map_err(anyhow::Error::from)?;
    match shared.database.append_client_request(id, &data).await? {
        ClientRequest::Queued(event) => {
            Ok((StatusCode::CREATED, Json(json!({ "event_id": event }))))
        }
        ClientRequest::Busy => Err(ApiError::new(
            StatusCode::CONFLICT,
            "The thread's harness is running a step",
        )),
        ClientRequest::ThreadNotAlive => {
            Err(ApiError::new(StatusCode::CONFLICT, "The thread is dead"))
        }
    }
}

/// `GET /threads/{id}/log`: rows after `after`. With `wait_ms`, it waits up to that long for a
/// first row, re-reading the database every [`POLL_INTERVAL`].
pub(super) async fn log(
    State(shared): State<Shared>,
    Path(id): Path<ThreadId>,
    Query(query): Query<LogQuery>,
) -> Result<Json<Value>, ApiError> {
    if query.after < 0 || !(1..=MAX_LIMIT).contains(&query.limit) || query.wait_ms > LOG_MAX_WAIT_MS
    {
        return Err(ApiError::bad_request(format!(
            "Expected after >= 0, 1 <= limit <= {MAX_LIMIT} and wait_ms <= {LOG_MAX_WAIT_MS}"
        )));
    }

    if shared.database.thread(id).await?.is_none() {
        return Err(ApiError::not_found("No such thread"));
    }

    let deadline = Instant::now() + Duration::from_millis(query.wait_ms);
    loop {
        let rows = shared
            .database
            .read_log(id, EventId(query.after), query.limit)
            .await?;
        if !rows.is_empty() || Instant::now() >= deadline {
            let next = rows.last().map_or(query.after, |row| row.event_id.0);

            return Ok(Json(json!({ "rows": rows, "next": next })));
        }
        sleep(POLL_INTERVAL).await;
    }
}
