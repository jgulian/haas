//! Public session HTTP API. Handlers translate [`SessionManager`] outcomes and
//! [`SessionConfigError`] to HTTP statuses and do no session logic themselves.
use std::sync::Arc;

use axum::{
    Json, Router,
    extract::{
        DefaultBodyLimit, Multipart, Path, Query, State,
        multipart::{MultipartError, MultipartRejection},
    },
    http::StatusCode,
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
    database::EventCursor,
    workspace::{WorkspaceData, WorkspaceManager},
};

use super::{
    ClientToolResult, SessionError, SessionManager,
    config::{SessionConfig, SessionConfigError},
};

struct AppState<W: WorkspaceManager> {
    sessions: Arc<SessionManager<W>>,
}

/// Session creation is multipart: a JSON `config` part and an `application/gzip` `archive`
/// part. Uploads are buffered, capped by the caller, and copied into a temporary file.
/// Clients answer client tool calls at `POST /threads/{thread_id}/tool_results/{call_id}`.
pub fn router<W: WorkspaceManager + 'static>(
    sessions: Arc<SessionManager<W>>,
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
        .route(
            "/threads/{thread_id}/tool_results/{call_id}",
            post(submit_tool_result::<W>),
        )
        .with_state(Arc::new(AppState { sessions }))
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

impl From<MultipartError> for ApiError {
    fn from(error: MultipartError) -> Self {
        Self {
            status: error.status(),
            message: error.body_text(),
        }
    }
}

impl From<SessionConfigError> for ApiError {
    fn from(error: SessionConfigError) -> Self {
        match error {
            SessionConfigError::Invalid(message) => Self {
                status: StatusCode::BAD_REQUEST,
                message,
            },
            SessionConfigError::Unsupported(message) => {
                Self::new(StatusCode::NOT_IMPLEMENTED, message)
            }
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

impl From<SessionError> for ApiError {
    fn from(error: SessionError) -> Self {
        match error {
            SessionError::NotFound => Self::new(StatusCode::NOT_FOUND, "Not found"),
            SessionError::Closed => Self::new(StatusCode::CONFLICT, "Session is closed"),
            SessionError::Other(error) => error.into(),
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.status, Json(json!({"error": self.message}))).into_response()
    }
}

async fn create<W: WorkspaceManager + 'static>(
    State(state): State<Arc<AppState<W>>>,
    multipart: Result<Multipart, MultipartRejection>,
) -> Result<(StatusCode, Json<SessionCreated>), ApiError> {
    let mut multipart = multipart.map_err(|_| {
        ApiError::new(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "Send multipart/form-data with config and archive parts",
        )
    })?;
    let mut config = None;
    let mut archive = None;
    while let Some(field) = multipart.next_field().await? {
        match field.name() {
            Some("config") if config.is_none() => {
                config = Some(SessionConfig::parse(&field.text().await?)?);
            }
            Some("archive") if archive.is_none() => {
                if field.content_type() != Some("application/gzip") {
                    return Err(ApiError::new(
                        StatusCode::UNSUPPORTED_MEDIA_TYPE,
                        "Send a tar.gz archive as application/gzip",
                    ));
                }
                archive = Some(field.bytes().await?);
            }
            _ => {
                return Err(ApiError::new(
                    StatusCode::BAD_REQUEST,
                    "Expected exactly one config part and one archive part",
                ));
            }
        }
    }
    let (Some(config), Some(archive)) = (config, archive) else {
        return Err(ApiError::new(
            StatusCode::BAD_REQUEST,
            "Expected exactly one config part and one archive part",
        ));
    };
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
    let created = state
        .sessions
        .start_session(
            config,
            WorkspaceData {
                archive: upload.path().to_owned(),
            },
        )
        .await?;

    Ok((
        StatusCode::CREATED,
        Json(SessionCreated {
            session_id: created.session_id,
            thread_id: created.initial_thread_id,
        }),
    ))
}

async fn stop<W: WorkspaceManager + 'static>(
    State(state): State<Arc<AppState<W>>>,
    Path(session_id): Path<String>,
) -> Result<StatusCode, ApiError> {
    state.sessions.stop_session(&session_id).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn send<W: WorkspaceManager + 'static>(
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

    state.sessions.send(&thread_id, &request.message).await?;
    Ok(StatusCode::ACCEPTED)
}

async fn submit_tool_result<W: WorkspaceManager + 'static>(
    State(state): State<Arc<AppState<W>>>,
    Path((thread_id, call_id)): Path<(String, String)>,
    Json(result): Json<ClientToolResult>,
) -> Result<StatusCode, ApiError> {
    state
        .sessions
        .submit_tool_result(&thread_id, &call_id, result)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn listen<W: WorkspaceManager + 'static>(
    State(state): State<Arc<AppState<W>>>,
    Path(thread_id): Path<String>,
    Query(query): Query<EventsQuery>,
) -> Result<Sse<impl Stream<Item = Result<Event, axum::Error>>>, ApiError> {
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
