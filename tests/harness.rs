#[path = "support/opencode.rs"]
mod opencode_support;

#[path = "support/server.rs"]
mod server;

#[path = "support/unavailable_harness.rs"]
mod unavailable_harness;

#[path = "support/mock_model.rs"]
mod mock_model;

use anyhow::{Context, Result, bail, ensure};
use async_trait::async_trait;
use axum::{Json, Router, routing::post};
use haas::harness::{
    Event, HarnessManager, Model, OpenCode, OpenCodeConfig, ThreadOptions,
    ToolInvocationPreparation, TurnOutcome, opencode_router,
};
use haas::{
    database::{Database, SqliteStore, Thread, WorkspaceRecord, WorkspaceState},
    session::{ClientTool, ClientToolResult, SessionConfig, SessionManager},
    tools::ToolOutput,
    vm::qemu::Qemu,
    workspace::{
        LocalWorkspaceManager, WorkspaceData, WorkspaceHint, WorkspaceManager, WorkspaceMetadata,
        WorkspaceRequest,
    },
};
use mock_model::{Model as MockModel, Step, opencode_config};
use serde_json::{Value, json};
use std::{path::Path, sync::Arc, time::Duration};
use tokio::{
    net::TcpListener,
    time::{sleep, timeout},
};

#[cfg(target_os = "linux")]
use std::os::unix::fs::PermissionsExt;

#[cfg(target_os = "linux")]
fn fake_server(directory: &Path, announcement: &str) -> Result<std::path::PathBuf> {
    let binary = directory.join("fake-opencode");
    std::fs::write(
        &binary,
        format!(
            "#!/bin/sh\n[ \"$*\" = 'serve --hostname 127.0.0.1 --port 0' ] || exit 2\necho $$ > child.pid\necho '{announcement}'\nexec sleep 300\n"
        ),
    )?;
    std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o755))?;
    Ok(binary)
}

#[cfg(target_os = "linux")]
async fn assert_child_stopped(directory: &Path) -> Result<()> {
    let pid = tokio::fs::read_to_string(directory.join("child.pid")).await?;
    let process = format!("/proc/{}", pid.trim());
    timeout(Duration::from_secs(5), async {
        while Path::new(&process).exists() {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await?;
    Ok(())
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn construction_launches_and_drop_stops_server() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let binary = fake_server(
        directory.path(),
        "opencode server listening on http://127.0.0.1:12345",
    )?;
    let (manager, _server) = start(binary, directory.path(), false).await?;
    // Different harness implementations can share the same async interface.
    let manager: Box<dyn HarnessManager> = Box::new(manager);
    drop(manager);
    assert_child_stopped(directory.path()).await
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn failed_startup_stops_child() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let binary = fake_server(
        directory.path(),
        "opencode server listening on http://127.0.0.1:invalid",
    )?;
    assert!(start(binary, directory.path(), false).await.is_err());
    assert_child_stopped(directory.path()).await
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn thread_models_need_no_config_endpoint() -> Result<()> {
    // Only session creation is supported; any /config request fails.
    let server = server::Server::start(Router::new().route(
        "/session",
        post(|Json(body): Json<Value>| async move {
            assert_eq!(
                body["metadata"]["haas_thread_options"]["model"],
                "test/small"
            );
            Json(json!({"id": "native-child"}))
        }),
    ))
    .await?;
    let directory = tempfile::tempdir()?;
    let binary = fake_server(
        directory.path(),
        &format!("opencode server listening on {}", server.url),
    )?;
    let (manager, _callbacks) = start(binary, directory.path(), false).await?;
    let id = manager
        .start_thread(ThreadOptions {
            model: Some(Model {
                provider: "test".into(),
                id: "small".into(),
            }),
            ..Default::default()
        })
        .await?;
    assert_eq!(id, "native-child");
    Ok(())
}

#[test]
fn model_parses_provider_and_id() {
    let model: Model = "test/small".parse().unwrap();
    assert_eq!(model.provider, "test");
    assert_eq!(model.id, "small");
}

#[test]
fn model_rejects_missing_parts() {
    for invalid in ["large", "", "provider/", "/model"] {
        let error = invalid.parse::<Model>().unwrap_err();
        assert_eq!(error.to_string(), "Expected provider/model");
    }
}

#[tokio::test]
#[ignore = "requires the patched OpenCode executable in .haas/bin/opencode"]
async fn real_opencode_lifetime() -> Result<()> {
    let directory = tempfile::tempdir()?;
    std::fs::write(
        directory.path().join("opencode.json"),
        r#"{"autoupdate":false,"share":"disabled"}"#,
    )?;
    let binary = Path::new(env!("CARGO_MANIFEST_DIR")).join(".haas/bin/opencode");
    let (manager, _server) = start(binary, directory.path(), true).await?;
    // A successful call proves the launched server is reachable and its listening
    // address was parsed correctly from the announcement line.
    manager.start_thread(ThreadOptions::default()).await?;
    drop(manager);
    Ok(())
}

async fn start(
    binary: impl AsRef<Path>,
    directory: &Path,
    real: bool,
) -> Result<(OpenCode, server::Server)> {
    let database = Database::new(SqliteStore::open(directory.join("haas.sqlite")).await?);
    let workspaces = Arc::new(LocalWorkspaceManager::<Qemu>::new(
        database.clone(),
        directory.join("workspaces"),
        Qemu::builder(directory.join("unused.qcow2")),
    )?);
    let plugin = Path::new(env!("CARGO_MANIFEST_DIR")).join(if real {
        ".haas/build/plugin.js"
    } else {
        "third_party/opencode/plugin.ts"
    });

    opencode_support::start(binary, directory, plugin, database, workspaces).await
}

/// A workspace without a VM, in which every shell command prints the same line.
struct FixedWorkspace {
    database: Database,
}

#[async_trait]
impl WorkspaceManager for FixedWorkspace {
    async fn create_workspace(&self, _: WorkspaceData) -> Result<WorkspaceRecord> {
        let record = WorkspaceRecord {
            id: "workspace".into(),
            state: WorkspaceState::Live,
        };
        self.database.create_workspace(record.clone()).await?;
        Ok(record)
    }

    async fn hint(&self, _: &str, _: WorkspaceHint) -> Result<()> {
        Ok(())
    }

    async fn execute(&self, _: &str, _: WorkspaceRequest) -> Result<ToolOutput> {
        Ok(ToolOutput {
            output: "hello from the workspace\n".into(),
            exit_code: Some(0),
        })
    }

    async fn metadata(&self, _: &str) -> Result<WorkspaceMetadata> {
        Ok(WorkspaceMetadata {
            directory: "/workspace".into(),
            worktree: "/workspace".into(),
            is_git_repo: false,
            platform: "linux".into(),
            date: "Mon Jan 01 2024".into(),
        })
    }

    async fn close_workspace(&self, _: &str) -> Result<()> {
        Ok(())
    }
}

type Sessions = SessionManager<Arc<FixedWorkspace>>;

/// Starts the OpenCode side of HaaS as a restarted service would: an empty OpenCode store,
/// into which each thread in `restore` is rebuilt from its log.
async fn launch(
    directory: &Path,
    database: &Database,
    workspaces: &Arc<FixedWorkspace>,
    restore: &[Thread],
) -> Result<(Arc<Sessions>, server::Server)> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let harness = OpenCode::new(OpenCodeConfig {
        binary: root.join(".haas/bin/opencode"),
        directory: directory.to_owned(),
        plugin: root.join(".haas/build/plugin.js"),
        service_url: format!("http://{}", listener.local_addr()?).parse()?,
    })
    .await?;
    for thread in restore {
        harness.restore_thread(thread).await?;
    }

    let sessions = Arc::new(SessionManager::new(
        database.clone(),
        Box::new(harness),
        workspaces.clone(),
    ));
    let server = server::Server::serve(
        listener,
        opencode_router(database.clone(), workspaces.clone(), sessions.clone()),
    )?;
    Ok((sessions, server))
}

async fn run_turn(sessions: &Arc<Sessions>, thread: &Thread, message: &str) -> Result<()> {
    let after = thread
        .events(0, usize::MAX)
        .await?
        .last()
        .map_or(0, |record| record.cursor);
    let mut events = sessions.listen(thread.id(), after).await?;
    sessions.send(thread.id(), message).await?;

    timeout(Duration::from_secs(60), async {
        while let Some(batch) = events.recv().await {
            for event in batch?.events {
                if let Event::TurnFinished { outcome } = event {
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

#[tokio::test]
#[ignore = "requires the patched OpenCode executable in .haas/bin/opencode"]
async fn restored_thread_continues_with_its_history() -> Result<()> {
    let model = MockModel::new(vec![
        Step::Tool {
            name: "bash",
            args: json!({"command": "echo hello", "description": "Say hello"}),
        },
        Step::Text("The command printed hello."),
        Step::Text("It printed hello from the workspace."),
    ]);
    let model_server = server::Server::start(model.router()).await?;
    let directory = tempfile::tempdir()?;
    std::fs::write(
        directory.path().join("opencode.json"),
        serde_json::to_vec(&opencode_config(&model_server.url))?,
    )?;
    let database = Database::new(SqliteStore::open(directory.path().join("haas.sqlite")).await?);
    let workspaces = Arc::new(FixedWorkspace {
        database: database.clone(),
    });

    let (sessions, server) = launch(directory.path(), &database, &workspaces, &[]).await?;
    let created = sessions
        .start_session(
            SessionConfig::default(),
            WorkspaceData {
                archive: "unused.tar.gz".into(),
            },
        )
        .await?;
    let thread = database
        .thread(&created.initial_thread_id)
        .await?
        .context("Thread missing")?;
    run_turn(&sessions, &thread, "Run the command.").await?;
    // Stopping the service loses OpenCode's store; only the HaaS log survives.
    drop(server);
    drop(sessions);

    let (sessions, _server) = launch(
        directory.path(),
        &database,
        &workspaces,
        std::slice::from_ref(&thread),
    )
    .await?;
    run_turn(&sessions, &thread, "What did it print?").await?;

    // OpenCode continues the restored history, so the log stays replayable.
    let sequences: Vec<u64> = thread
        .events(0, usize::MAX)
        .await?
        .iter()
        .filter_map(|record| record.native.as_ref()?["durable"]["seq"].as_u64())
        .collect();
    assert_eq!(sequences, (0..sequences.len() as u64).collect::<Vec<_>>());

    let requests = model.requests.lock().unwrap();
    let [.., (_, before), (_, after)] = requests.as_slice() else {
        bail!("Expected a model request on each side of the restart");
    };
    let before = before["messages"].as_array().context("Messages missing")?;
    let after = after["messages"].as_array().context("Messages missing")?;
    // The model sees the pre-restart history unchanged, then the answer and the new prompt.
    assert_eq!(after.len(), before.len() + 2);
    assert_eq!(after[..before.len()], before[..]);
    assert_eq!(after[before.len()]["content"], "The command printed hello.");
    assert!(
        after[before.len() + 1]
            .to_string()
            .contains("What did it print?")
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires the patched OpenCode executable in .haas/bin/opencode"]
async fn client_tool_is_offered_to_the_model_and_answered_by_the_client() -> Result<()> {
    let model = MockModel::new(vec![
        Step::Tool {
            name: "lookup",
            args: json!({"key": "k"}),
        },
        Step::Text("The value is ready."),
    ]);
    let model_server = server::Server::start(model.router()).await?;
    let directory = tempfile::tempdir()?;
    std::fs::write(
        directory.path().join("opencode.json"),
        serde_json::to_vec(&opencode_config(&model_server.url))?,
    )?;
    let database = Database::new(SqliteStore::open(directory.path().join("haas.sqlite")).await?);
    let workspaces = Arc::new(FixedWorkspace {
        database: database.clone(),
    });
    let (sessions, _server) = launch(directory.path(), &database, &workspaces, &[]).await?;
    let created = sessions
        .start_session(
            SessionConfig {
                tools: vec![ClientTool {
                    name: "lookup".into(),
                    description: "Look up a value by key.".into(),
                    parameters: json!({
                        "type": "object",
                        "properties": {"key": {"type": "string"}},
                        "required": ["key"],
                    })
                    .to_string(),
                }],
                ..SessionConfig::default()
            },
            WorkspaceData {
                archive: "unused.tar.gz".into(),
            },
        )
        .await?;
    let thread_id = created.initial_thread_id;
    let mut events = sessions.listen(&thread_id, 0).await?;
    sessions.send(&thread_id, "Look up k.").await?;

    let mut answered = Vec::new();
    timeout(Duration::from_secs(60), async {
        while let Some(batch) = events.recv().await {
            for event in batch?.events {
                match event {
                    Event::ToolRequested {
                        call_id,
                        tool,
                        args,
                        preparation: Some(ToolInvocationPreparation::Client),
                        ..
                    } => {
                        answered.push((tool, args));
                        sessions.submit_tool_result(
                            &thread_id,
                            &call_id,
                            ClientToolResult::Output("value of k".into()),
                        )?;
                    }
                    Event::TurnFinished { outcome } => {
                        ensure!(
                            outcome == TurnOutcome::Completed,
                            "Turn failed: {outcome:?}"
                        );
                        return Ok(());
                    }
                    _ => {}
                }
            }
        }
        bail!("Event stream ended before the turn finished")
    })
    .await??;
    assert_eq!(answered, [("lookup".to_owned(), json!({"key": "k"}))]);

    let requests = model.requests.lock().unwrap();
    let [(_, first), .., (_, last)] = requests.as_slice() else {
        bail!("Expected model requests before and after the tool call");
    };
    let offered = first["tools"]
        .as_array()
        .context("Tools missing")?
        .iter()
        .find(|tool| tool["function"]["name"] == "lookup")
        .context("Client tool was not offered to the model")?;
    assert_eq!(
        offered["function"]["description"],
        "Look up a value by key."
    );
    assert_eq!(
        offered["function"]["parameters"]["properties"]["key"]["type"],
        "string"
    );
    let tool_message = last["messages"]
        .as_array()
        .context("Messages missing")?
        .iter()
        .find(|message| message["role"] == "tool")
        .context("Tool result missing")?;
    assert!(tool_message["content"].to_string().contains("value of k"));
    Ok(())
}
