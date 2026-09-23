use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use axum::{Json, Router, extract::State, http::HeaderMap, routing::post};
use futures_util::StreamExt;
use haas::{
    database::{Database, SqliteStore},
    harness::{Event, EventBatch, OpenCode, OpenCodeConfig, TurnOutcome, opencode_router},
    session::{SessionCreated, SessionManager, router as session_router},
    workspace::{
        Accelerator, LocalWorkspaceManager, ProxyWorkspaceManager, Qemu, SshConfig,
        WorkspaceManager, remote_router,
    },
};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::net::TcpListener;

use crate::{server::Server, sse};

pub(crate) enum Step {
    Tool { name: &'static str, args: Value },
    Text(&'static str),
}

pub(crate) struct Model {
    steps: Vec<Step>,
    pub(crate) requests: Mutex<Vec<(String, Value)>>,
}

async fn completion(
    State(model): State<Arc<Model>>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> impl axum::response::IntoResponse {
    let (delta, finish) = if headers
        .get("x-haas-agent")
        .is_some_and(|agent| agent == "build")
    {
        let mut requests = model.requests.lock().unwrap();
        let index = requests.len();
        let session = headers
            .get("x-haas-session-id")
            .and_then(|id| id.to_str().ok())
            .unwrap_or_default();
        requests.push((session.into(), body));

        match model.steps.get(index) {
            Some(Step::Tool { name, args }) => (
                json!({"tool_calls": [{"index": 0, "id": format!("call_{index}"), "type": "function", "function": {"name": name, "arguments": args.to_string()}}]}),
                "tool_calls",
            ),
            Some(Step::Text(text)) => (json!({"content": text}), "stop"),
            None => (json!({"content": "Unexpected extra model request"}), "stop"),
        }
    } else {
        // Title generation is independent of the main turn.
        (json!({"content": "Workspace tool test"}), "stop")
    };

    let chunks = [
        json!({"id":"mock", "object":"chat.completion.chunk", "model":"mock", "choices":[{"index":0,"delta":delta,"finish_reason":null}]}),
        json!({"id":"mock", "object":"chat.completion.chunk", "model":"mock", "choices":[{"index":0,"delta":{},"finish_reason":finish}],"usage":{"prompt_tokens":10,"completion_tokens":4,"total_tokens":14}}),
    ];
    let stream = chunks
        .iter()
        .map(|chunk| format!("data: {chunk}\n\n"))
        .collect::<String>()
        + "data: [DONE]\n\n";

    ([("content-type", "text/event-stream")], stream)
}

pub(crate) struct Environment {
    pub(crate) service_url: String,
    pub(crate) database: Database,
    pub(crate) database_path: PathBuf,
    pub(crate) workspaces: Arc<LocalWorkspaceManager<Qemu>>,
    pub(crate) model: Arc<Model>,
    pub(crate) archive: PathBuf,
    _server: Server,
    _workspace_server: Option<Server>,
    _directory: TempDir,
}

impl Environment {
    pub(crate) async fn start(steps: Vec<Step>) -> Result<Self> {
        Self::start_configured(steps, false).await
    }

    pub(crate) async fn start_remote(steps: Vec<Step>) -> Result<Self> {
        Self::start_configured(steps, true).await
    }

    async fn start_configured(steps: Vec<Step>, remote: bool) -> Result<Self> {
        let image = PathBuf::from(
            std::env::var("HAAS_QEMU_IMAGE")
                .context("Set HAAS_QEMU_IMAGE to the prepared Alpine image directory")?,
        );
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let directory = tempfile::tempdir()?;
        let harness_directory = directory.path().join("harness");
        let source = directory.path().join("source");
        std::fs::create_dir(&harness_directory)?;
        std::fs::create_dir(&source)?;
        std::fs::write(source.join("input.txt"), "Hello from workspace\n")?;

        let archive = directory.path().join("workspace.tar.gz");
        let archived = tokio::process::Command::new("tar")
            .arg("-czf")
            .arg(&archive)
            .arg("-C")
            .arg(&source)
            .arg(".")
            .output()
            .await?;
        ensure!(
            archived.status.success(),
            "Create archive: {}",
            String::from_utf8_lossy(&archived.stderr)
        );

        let config = Qemu::builder(image.join("base.qcow2"))
            .seed(image.join("seed.img"))
            .ssh(SshConfig {
                identity_file: Some(image.join("id_ed25519")),
                ..Default::default()
            })
            .accelerator(Accelerator::Tcg);

        let database_path = directory.path().join("haas.sqlite");
        let database = Database::new(SqliteStore::open(&database_path).await?);
        let workspaces = Arc::new(LocalWorkspaceManager::<Qemu>::new(
            database.clone(),
            directory.path().join("workspaces"),
            config,
        )?);

        let (manager, workspace_server): (Arc<dyn WorkspaceManager>, _) = if remote {
            let server = Server::start(remote_router(workspaces.clone(), 64 * 1024 * 1024)).await?;
            (
                Arc::new(ProxyWorkspaceManager::new(server.url.parse()?)?),
                Some(server),
            )
        } else {
            (workspaces.clone(), None)
        };

        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let service_url = format!("http://{}", listener.local_addr()?);
        let model = Arc::new(Model {
            steps,
            requests: Mutex::new(Vec::new()),
        });
        let mut app = Router::new()
            .route("/v1/chat/completions", post(completion))
            .with_state(model.clone());
        let config = json!({
            "autoupdate": false, "share": "disabled", "model": "mock/mock", "small_model": "mock/mock",
            "provider": {"mock": {
                "npm": "@ai-sdk/openai-compatible", "name": "mock",
                "options": {"baseURL": format!("{service_url}/v1"), "apiKey": "mock"},
                "models": {"mock": {"name": "mock", "limit": {"context": 32000, "output": 1000}}}
            }}
        });
        std::fs::write(
            harness_directory.join("opencode.json"),
            serde_json::to_vec(&config)?,
        )?;

        let harness = OpenCode::new(OpenCodeConfig {
            binary: root.join(".haas/bin/opencode"),
            directory: harness_directory,
            plugin: root.join(".haas/build/plugin.js"),
            service_url: service_url.parse()?,
        })
        .await?;
        let sessions = Arc::new(SessionManager::new(
            database.clone(),
            Box::new(harness),
            manager.clone(),
        ));
        app = app
            .merge(session_router(sessions.clone(), 64 * 1024 * 1024))
            .merge(opencode_router(database.clone(), manager, sessions));
        let server = Server::serve(listener, app)?;

        Ok(Self {
            service_url,
            database,
            database_path,
            workspaces,
            model,
            archive,
            _server: server,
            _workspace_server: workspace_server,
            _directory: directory,
        })
    }

    pub(crate) async fn create_session(&self) -> Result<SessionCreated> {
        Ok(reqwest::Client::new()
            .post(format!("{}/sessions?harness=opencode", self.service_url))
            .header("content-type", "application/gzip")
            .body(tokio::fs::read(&self.archive).await?)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?)
    }

    pub(crate) async fn run_turn(&self, thread_id: &str, message: &str) -> Result<()> {
        let client = reqwest::Client::new();
        let response = client
            .get(format!("{}/threads/{thread_id}/events", self.service_url))
            .send()
            .await?
            .error_for_status()?;
        let mut events = Box::pin(sse::events(response));
        client
            .post(format!("{}/threads/{thread_id}/messages", self.service_url))
            .json(&json!({"message": message}))
            .send()
            .await?
            .error_for_status()?;

        tokio::time::timeout(Duration::from_secs(90), async {
            while let Some(event) = events.next().await {
                let event = event?;
                ensure!(event.event == "events", "{}", event.data);
                let batch: EventBatch = serde_json::from_str(&event.data)?;
                for event in batch.events {
                    if let Event::TurnFinished { outcome, .. } = event {
                        ensure!(
                            outcome == TurnOutcome::Completed,
                            "Turn failed: {outcome:?}"
                        );
                        return Ok(());
                    }
                }
            }
            bail!("Event stream ended before the turn finished")
        })
        .await?
    }

    pub(crate) async fn delete_session(&self, session_id: &str) -> Result<()> {
        reqwest::Client::new()
            .delete(format!("{}/sessions/{session_id}", self.service_url))
            .send()
            .await?
            .error_for_status()?;
        Ok(())
    }
}
