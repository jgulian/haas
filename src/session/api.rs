use std::sync::Arc;

use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::{
        IntoResponse, Response, Sse,
        sse::{Event, KeepAlive},
    },
    routing::{delete, get, post},
};
use futures_util::{Stream, stream};
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::{
    database::{Database, EventCursor, ThreadStatus},
    harness::HarnessType,
    workspace::{WorkspaceData, manager::WorkspaceManager},
};

use super::manager::SessionManager;

struct AppState<W: WorkspaceManager> {
    sessions: Arc<SessionManager<W>>,
    database: Database,
}

/// Archive uploads are buffered, capped by the caller, and copied into a temporary file.
pub fn router<W: WorkspaceManager<Data = WorkspaceData> + 'static>(
    sessions: Arc<SessionManager<W>>,
    database: Database,
    max_archive_bytes: usize,
) -> Router {
    Router::new()
        .route(
            "/sessions",
            post(create::<W>).layer(DefaultBodyLimit::max(max_archive_bytes)),
        )
        .route("/sessions/{session_id}", delete(stop::<W>))
        .route("/threads/{thread_id}/messages", post(send::<W>))
        .route("/threads/{thread_id}/events", get(listen::<W>))
        .with_state(Arc::new(AppState { sessions, database }))
}

#[derive(Deserialize)]
struct SessionCreate {
    harness: HarnessType,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct SessionCreated {
    pub session_id: String,
    pub thread_id: String,
}

#[derive(Deserialize)]
struct MessageSend {
    message: String,
}

#[derive(Default, Deserialize)]
struct EventsQuery {
    #[serde(default)]
    after: EventCursor,
}

struct ApiError {
    status: StatusCode,
    message: String,
}

impl ApiError {
    fn new(status: StatusCode, message: &str) -> Self {
        Self {
            status,
            message: message.into(),
        }
    }
}

impl From<anyhow::Error> for ApiError {
    fn from(error: anyhow::Error) -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            message: format!("{error:#}"),
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.status, Json(json!({"error": self.message}))).into_response()
    }
}

async fn create<W: WorkspaceManager<Data = WorkspaceData>>(
    State(state): State<Arc<AppState<W>>>,
    Query(request): Query<SessionCreate>,
    headers: HeaderMap,
    archive: Bytes,
) -> Result<(StatusCode, Json<SessionCreated>), ApiError> {
    if headers
        .get("content-type")
        .and_then(|value| value.to_str().ok())
        != Some("application/gzip")
    {
        return Err(ApiError::new(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "Send a tar.gz archive as application/gzip",
        ));
    }
    if archive.is_empty() {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "Workspace archive cannot be empty",
        ));
    }

    let upload = tempfile::NamedTempFile::new().map_err(anyhow::Error::from)?;
    tokio::fs::write(upload.path(), archive)
        .await
        .map_err(anyhow::Error::from)?;
    let session_id = state
        .sessions
        .start_session(
            request.harness,
            WorkspaceData {
                archive: upload.path().to_owned(),
            },
        )
        .await?;

    let session = state.database.session(&session_id).await?.ok_or_else(|| {
        ApiError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Created session is missing",
        )
    })?;
    let thread = session.threads().await?.into_iter().next().ok_or_else(|| {
        ApiError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Created thread is missing",
        )
    })?;

    Ok((
        StatusCode::CREATED,
        Json(SessionCreated {
            session_id,
            thread_id: thread.id().into(),
        }),
    ))
}

async fn stop<W: WorkspaceManager>(
    State(state): State<Arc<AppState<W>>>,
    Path(session_id): Path<String>,
) -> Result<StatusCode, ApiError> {
    if state.database.session(&session_id).await?.is_none() {
        return Err(ApiError::new(StatusCode::NOT_FOUND, "Session not found"));
    }

    state.sessions.stop_session(&session_id).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn send<W: WorkspaceManager>(
    State(state): State<Arc<AppState<W>>>,
    Path(thread_id): Path<String>,
    Json(request): Json<MessageSend>,
) -> Result<StatusCode, ApiError> {
    if request.message.trim().is_empty() {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "Message cannot be empty",
        ));
    }

    let thread = state
        .database
        .thread(&thread_id)
        .await?
        .ok_or_else(|| ApiError::new(StatusCode::NOT_FOUND, "Thread not found"))?;
    let record = thread
        .record()
        .await?
        .ok_or_else(|| ApiError::new(StatusCode::NOT_FOUND, "Thread not found"))?;
    if record.status != ThreadStatus::Active {
        return Err(ApiError::new(StatusCode::CONFLICT, "Thread is not active"));
    }

    state.sessions.send(&thread_id, &request.message).await?;
    Ok(StatusCode::ACCEPTED)
}

async fn listen<W: WorkspaceManager>(
    State(state): State<Arc<AppState<W>>>,
    Path(thread_id): Path<String>,
    Query(query): Query<EventsQuery>,
) -> Result<Sse<impl Stream<Item = Result<Event, axum::Error>>>, ApiError> {
    if state.database.thread(&thread_id).await?.is_none() {
        return Err(ApiError::new(StatusCode::NOT_FOUND, "Thread not found"));
    }

    let receiver = state.sessions.listen(&thread_id, query.after).await?;
    let stream = stream::unfold(Some(receiver), |receiver| async move {
        let mut receiver = receiver?;
        let result = receiver.recv().await?;

        let (event, next) = match result {
            Ok(batch) => (
                Event::default()
                    .event("events")
                    .id(batch.cursor.to_string())
                    .json_data(&batch),
                Some(receiver),
            ),
            Err(error) => (
                Event::default()
                    .event("error")
                    .json_data(json!({"error": format!("{error:#}")})),
                None,
            ),
        };

        Some((event, next))
    });

    Ok(Sse::new(stream).keep_alive(KeepAlive::default()))
}
