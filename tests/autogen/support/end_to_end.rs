use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

use anyhow::{Context, Result, ensure};
use axum::{Json, Router, extract::State, http::HeaderMap, routing::post};
use haas::{
    database::{Database, SqliteStore},
    harness::{
        HarnessType,
        manager::HarnessManager,
        opencode::{OpenCode, OpenCodeConfig},
    },
    session::{api, manager::SessionManager},
    workspace::{
        LocalWorkspaceManager, WorkspaceConfig, WorkspaceData,
        manager::WorkspaceManager,
        qemu::{Accelerator, Qemu, SshConfig},
        remote::proxy::ProxyWorkspaceManager,
        vm::Vm,
    },
};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::{net::TcpListener, task::JoinHandle};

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

pub(crate) struct Environment<V: Vm = Qemu> {
    pub(crate) service_url: String,
    pub(crate) database: Database,
    pub(crate) database_path: PathBuf,
    pub(crate) workspaces: Arc<LocalWorkspaceManager<V>>,
    pub(crate) model: Arc<Model>,
    pub(crate) archive: PathBuf,
    pub(crate) harness_url: String,
    _server: Server,
    _workspace_server: Option<Server>,
    _directory: TempDir,
}

struct Server(JoinHandle<()>);

impl Drop for Server {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl Environment {
    pub(crate) async fn start(steps: Vec<Step>) -> Result<Self> {
        let image = PathBuf::from(
            std::env::var("HAAS_QEMU_IMAGE")
                .context("Set HAAS_QEMU_IMAGE to the prepared Alpine image directory")?,
        );
        Self::start_with(steps, |_| {
            Ok(WorkspaceConfig {
                vm: Qemu::builder()
                    .disk(image.join("base.qcow2"))
                    .seed(image.join("seed.img"))
                    .ssh(SshConfig {
                        identity_file: Some(image.join("id_ed25519")),
                        ..Default::default()
                    })
                    .accelerator(Accelerator::Tcg),
                ..Default::default()
            })
        })
        .await
    }
}

impl<V: Vm + 'static> Environment<V> {
    pub(crate) async fn start_with(
        steps: Vec<Step>,
        configure: impl FnOnce(&Path) -> Result<WorkspaceConfig<V::Config>>,
    ) -> Result<Self> {
        Self::start_configured(steps, configure, false).await
    }

    #[allow(dead_code)] // This helper is shared by local-only test binaries too.
    pub(crate) async fn start_remote(
        steps: Vec<Step>,
        configure: impl FnOnce(&Path) -> Result<WorkspaceConfig<V::Config>>,
    ) -> Result<Self> {
        Self::start_configured(steps, configure, true).await
    }

    async fn start_configured(
        steps: Vec<Step>,
        configure: impl FnOnce(&Path) -> Result<WorkspaceConfig<V::Config>>,
        remote: bool,
    ) -> Result<Self> {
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

        let config = configure(&archive)?;

        let database_path = directory.path().join("haas.sqlite");
        let database = Database::new(Arc::new(SqliteStore::open(&database_path).await?));
        let workspaces = Arc::new(LocalWorkspaceManager::<V>::new(
            database.clone(),
            directory.path().join("workspaces"),
            config,
        )?);

        let (manager, workspace_server): (Arc<dyn WorkspaceManager<Data = WorkspaceData>>, _) =
            if remote {
                let listener = TcpListener::bind("127.0.0.1:0").await?;
                let url = format!("http://{}", listener.local_addr()?);
                let app =
                    haas::workspace::remote::api::router(workspaces.clone(), 64 * 1024 * 1024);
                let server = Server(tokio::spawn(async move {
                    axum::serve(listener, app).await.unwrap();
                }));
                (
                    Arc::new(ProxyWorkspaceManager::new(url.parse()?)?),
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
        let harness_url = harness.server_url().to_owned();
        let sessions = Arc::new(SessionManager::new(
            database.clone(),
            HashMap::from([(
                HarnessType::OpenCode,
                Box::new(harness) as Box<dyn HarnessManager>,
            )]),
            manager.clone(),
        ));
        app = app
            .merge(api::router(
                sessions.clone(),
                database.clone(),
                64 * 1024 * 1024,
            ))
            .merge(haas::harness::opencode::api::router(
                database.clone(),
                manager,
                sessions,
            ));
        let server = Server(tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        }));

        Ok(Self {
            service_url,
            database,
            database_path,
            workspaces,
            model,
            archive,
            harness_url,
            _server: server,
            _workspace_server: workspace_server,
            _directory: directory,
        })
    }
}
