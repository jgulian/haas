use std::sync::Arc;

use axum::Json;
use axum::extract::{Multipart, Query, State};
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use tokio::fs::File;
use tokio::io::AsyncWriteExt;

use crate::config::{InstanceConfig, SessionConfig};
use crate::leases;
use file_store::FileStore;

/// The most a create-session request can carry, almost all of it its workspace archive.
pub(super) const MAX_CREATE_SESSION_BYTES: usize = 1 << 30;

#[derive(Deserialize)]
pub(super) struct CreateSessionQuery {
    /// Whether the session is added frozen, by [`leases::add_session`].
    #[serde(default)]
    frozen: bool,
}

#[derive(Serialize)]
pub(super) struct CreateSessionResponse {
    session: u64,
}

/// Creates a session with its workspace and one agent, each free for a worker to take. The request
/// is multipart: a `config` part, the session's config as JSON, and an optional
/// `workspace_archive` part, a tar.gz for the workspace. The archive is in `file_store` under the
/// session before a worker can take the workspace, and the workspace's config has its key.
///
/// It's a 400 when a part is unknown or repeated or there's no config, a 422 when the config isn't
/// valid, and a 500 when the archive can't be put or the workspace ends before the agent attaches,
/// which happens when a workspace worker takes it and it can't start.
pub(super) async fn create_session<F: FileStore>(
    State(pool): State<PgPool>,
    State(file_store): State<Arc<F>>,
    Query(query): Query<CreateSessionQuery>,
    mut request: Multipart,
) -> Result<Json<CreateSessionResponse>, StatusCode> {
    let received = tempfile::tempdir().expect("A temporary directory can be made");
    let mut config = None;
    let mut archive = None;
    while let Some(mut part) = request
        .next_field()
        .await
        .map_err(|_| StatusCode::BAD_REQUEST)?
    {
        match part.name() {
            Some("config") if config.is_none() => {
                let json = part.bytes().await.map_err(|_| StatusCode::BAD_REQUEST)?;
                let parsed = serde_json::from_slice::<SessionConfig>(&json)
                    .map_err(|_| StatusCode::UNPROCESSABLE_ENTITY)?;
                config = Some(parsed);
            }
            Some("workspace_archive") if archive.is_none() => {
                let path = received.path().join("workspace.tar.gz");
                let mut file = File::create(&path)
                    .await
                    .expect("A file can be made in a temporary directory");
                while let Some(chunk) = part.chunk().await.map_err(|_| StatusCode::BAD_REQUEST)? {
                    file.write_all(&chunk)
                        .await
                        .expect("A file in a temporary directory can be written");
                }
                file.flush()
                    .await
                    .expect("A file in a temporary directory can be written");
                archive = Some(path);
            }
            _ => return Err(StatusCode::BAD_REQUEST),
        }
    }
    let Some(mut config) = config else {
        return Err(StatusCode::BAD_REQUEST);
    };

    let session = leases::add_session(&pool, query.frozen).await;
    config.workspace.workspace_path = match archive {
        Some(archive) => {
            let key = format!("{session}/workspace.tar.gz");
            file_store
                .put(&key, &archive)
                .await
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
            Some(key)
        }
        None => None,
    };
    let workspace = InstanceConfig::Workspace(config.workspace);
    leases::add_instance(&pool, session, &workspace)
        .await
        .expect("A new session always takes its first instance");

    let agent = InstanceConfig::Agent(config.harness);
    let agent = leases::add_instance(&pool, session, &agent).await;
    if agent.is_none() {
        return Err(StatusCode::INTERNAL_SERVER_ERROR);
    }

    Ok(Json(CreateSessionResponse {
        session: session as u64,
    }))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::fs;
    use std::num::{NonZeroU16, NonZeroU32};
    use std::sync::Arc;

    use axum::Json;
    use axum::body::Body;
    use axum::extract::{FromRequest, Multipart, Query, State};
    use axum::http::Request;
    use axum::http::header::CONTENT_TYPE;
    use sqlx::PgPool;
    use sqlx::types;

    use super::{CreateSessionQuery, create_session};
    use crate::config::{
        HarnessConfig, InstanceConfig, ModelRequestHandler, SessionConfig, WorkspaceConfig,
    };
    use crate::leases::InstanceKind;
    use file_store::FileStore;
    use file_store::local::LocalFileStore;
    use harness_standard::McpServer;
    use testing::TestDatabase;

    #[tokio::test]
    async fn creating_a_session_stores_its_archive_and_adds_its_workspace_and_agent() {
        // Setup
        let test_database = TestDatabase::create().await;
        let pool = PgPool::connect_with(test_database.connect_options.clone())
            .await
            .unwrap();
        crate::database::create_tables(&pool).await;
        let scratch = testing::scratch();
        let file_store = Arc::new(LocalFileStore::open(scratch.path().join("file-store")));
        let config = SessionConfig {
            harness: HarnessConfig {
                model: "open-test-model".into(),
                reasoning_effort: None,
                context_window: 272000,
                mcp_servers: HashMap::from([(
                    "docs".into(),
                    McpServer {
                        url: "http://localhost/mcp".into(),
                        credentials: Some("test".into()),
                    },
                )]),
                model_request_handler: ModelRequestHandler::Remote {
                    url: "http://localhost/v1/responses".into(),
                    credentials: "test".into(),
                },
            },
            workspace: WorkspaceConfig {
                memory_gbs: NonZeroU16::new(4).unwrap(),
                cpus: NonZeroU16::new(2).unwrap(),
                disk_gbs: NonZeroU32::new(8).unwrap(),
                workspace_path: None,
            },
        };
        let body = format!(
            "--haas\r\n\
             Content-Disposition: form-data; name=\"config\"\r\n\r\n\
             {}\r\n\
             --haas\r\n\
             Content-Disposition: form-data; name=\"workspace_archive\"; \
             filename=\"workspace.tar.gz\"\r\n\r\n\
             archive\r\n\
             --haas--\r\n",
            serde_json::to_string(&config).unwrap(),
        );
        let request = Request::builder()
            .header(CONTENT_TYPE, "multipart/form-data; boundary=haas")
            .body(Body::from(body))
            .unwrap();
        let request = Multipart::from_request(request, &()).await.unwrap();

        // Execution
        let Json(created) = create_session(
            State(pool.clone()),
            State(file_store.clone()),
            Query(CreateSessionQuery { frozen: false }),
            request,
        )
        .await
        .unwrap();

        // Checks
        let key = format!("{}/workspace.tar.gz", created.session);
        let stored = scratch.path().join("stored.tar.gz");
        file_store.fetch(&key, &stored).await.unwrap();
        let instances: Vec<(InstanceKind, types::Json<InstanceConfig>)> =
            sqlx::query_as("SELECT kind, config FROM instances WHERE session = $1 ORDER BY id")
                .bind(created.session as i64)
                .fetch_all(&pool)
                .await
                .unwrap();
        let instances: Vec<_> = instances
            .into_iter()
            .map(|(kind, types::Json(config))| (kind, config))
            .collect();
        let workspace = WorkspaceConfig {
            workspace_path: Some(key),
            ..config.workspace
        };
        assert_eq!(fs::read(&stored).unwrap(), b"archive");
        assert_eq!(
            instances,
            vec![
                (
                    InstanceKind::Workspace,
                    InstanceConfig::Workspace(workspace)
                ),
                (InstanceKind::Agent, InstanceConfig::Agent(config.harness)),
            ]
        );
    }
}
