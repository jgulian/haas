use std::sync::Arc;

use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{delete, get, post},
};
use serde_json::json;

use crate::workspace::{
    WorkspaceData, WorkspaceHint,
    manager::{WorkspaceManager, WorkspaceMetadata, WorkspaceRequest},
};
use crate::{database::WorkspaceRecord, tools::ToolOutput};

type Manager = Arc<dyn WorkspaceManager>;

/// Internal workspace API. The outer binary owns the HTTP listener.
pub fn router(manager: Manager, max_archive_bytes: usize) -> Router {
    Router::new()
        .route(
            "/workspaces",
            post(create).layer(DefaultBodyLimit::max(max_archive_bytes)),
        )
        .route("/workspaces/{id}", delete(close))
        .route("/workspaces/{id}/hints", post(hint))
        .route("/workspaces/{id}/execute", post(execute))
        .route("/workspaces/{id}/metadata", get(metadata))
        .with_state(manager)
}

struct ApiError(anyhow::Error);

impl From<anyhow::Error> for ApiError {
    fn from(error: anyhow::Error) -> Self {
        Self(error)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({"error": format!("{:#}", self.0)})),
        )
            .into_response()
    }
}

async fn create(
    State(manager): State<Manager>,
    headers: HeaderMap,
    archive: Bytes,
) -> Result<Response, ApiError> {
    if headers
        .get("content-type")
        .and_then(|value| value.to_str().ok())
        != Some("application/gzip")
    {
        return Ok((
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "Expected application/gzip",
        )
            .into_response());
    }
    if archive.is_empty() {
        return Ok((StatusCode::BAD_REQUEST, "Workspace archive cannot be empty").into_response());
    }

    let upload = tempfile::NamedTempFile::new().map_err(anyhow::Error::from)?;
    tokio::fs::write(upload.path(), archive)
        .await
        .map_err(anyhow::Error::from)?;
    let record: WorkspaceRecord = manager
        .create_workspace(WorkspaceData {
            archive: upload.path().into(),
        })
        .await?;
    Ok((StatusCode::CREATED, Json(record)).into_response())
}

async fn execute(
    State(manager): State<Manager>,
    Path(id): Path<String>,
    Json(request): Json<WorkspaceRequest>,
) -> Result<Json<ToolOutput>, ApiError> {
    Ok(Json(manager.execute(&id, request).await?))
}

async fn hint(
    State(manager): State<Manager>,
    Path(id): Path<String>,
    Json(hint): Json<WorkspaceHint>,
) -> Result<StatusCode, ApiError> {
    tokio::spawn(async move { manager.hint(&id, hint).await })
        .await
        .map_err(anyhow::Error::from)??;
    Ok(StatusCode::NO_CONTENT)
}

async fn metadata(
    State(manager): State<Manager>,
    Path(id): Path<String>,
) -> Result<Json<WorkspaceMetadata>, ApiError> {
    Ok(Json(manager.metadata(&id).await?))
}

async fn close(
    State(manager): State<Manager>,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    manager.close_workspace(&id).await?;
    Ok(StatusCode::NO_CONTENT)
}
