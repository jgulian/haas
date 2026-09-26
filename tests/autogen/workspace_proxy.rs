#[path = "support/invocations.rs"]
mod invocations;

#[path = "support/server.rs"]
mod server;

#[path = "support/sse.rs"]
mod sse;

#[allow(dead_code)]
#[path = "support/end_to_end.rs"]
mod support;

#[path = "support/inspect.rs"]
mod inspect;

use std::{process::Stdio, time::Duration};

use anyhow::{Context, Result};
use haas::{
    database::{
        Database, SessionRecord, SqliteStore, ThreadRecord, ToolInvocationInput,
        ToolInvocationPreparation, ToolInvocationStart, WorkspaceState,
    },
    harness::HarnessType,
    tools::{ReadFile, WorkspaceOperation, WriteFile},
    workspace::{
        ProxyWorkspaceManager, WorkspaceData, WorkspaceHint, WorkspaceManager, WorkspaceRequest,
    },
};
use serde_json::json;
use tokio::io::{AsyncBufReadExt, BufReader};

/// Run with HAAS_QEMU_IMAGE set and QEMU on PATH: cargo test --test workspace_proxy -- --ignored
#[tokio::test]
#[ignore = "requires QEMU and HAAS_QEMU_IMAGE"]
async fn workspace_binary_routes_independent_workspaces() -> Result<()> {
    let image = std::env::var("HAAS_QEMU_IMAGE")
        .context("Set HAAS_QEMU_IMAGE to the prepared Alpine image directory")?;
    let root = tempfile::tempdir()?;
    let source = root.path().join("source");
    std::fs::create_dir(&source)?;
    std::fs::write(source.join("input.txt"), "remote result")?;
    let archive = root.path().join("archive.tar.gz");
    let archived = tokio::process::Command::new("tar")
        .arg("-czf")
        .arg(&archive)
        .arg("-C")
        .arg(&source)
        .arg(".")
        .status()
        .await?;
    assert!(archived.success());

    let mut server = tokio::process::Command::new(env!("CARGO_BIN_EXE_workspace-server"))
        .current_dir(root.path())
        .env("HAAS_STATE_DIR", root.path().join("remote"))
        .env("HAAS_DATABASE", root.path().join("shared.sqlite"))
        .env("HAAS_QEMU_IMAGE", image)
        .env("HAAS_QEMU_ACCELERATOR", "tcg")
        .env("HAAS_HOST", "127.0.0.1")
        .env("HAAS_PORT", "0")
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()?;
    let mut output = BufReader::new(server.stdout.take().unwrap()).lines();
    let line = tokio::time::timeout(Duration::from_secs(10), output.next_line())
        .await??
        .context("Server exited")?;
    let (_, url) = line
        .split_once("Haas workspace server listening on ")
        .context("Missing server address")?;
    let proxy = ProxyWorkspaceManager::new(url.parse()?)?;
    let create = || {
        proxy.create_workspace(WorkspaceData {
            archive: archive.clone(),
        })
    };
    let (first, second) = tokio::try_join!(create(), create())?;
    assert_ne!(first.id, second.id);
    // The source archive can disappear: the server owns its uploaded copy.
    std::fs::remove_file(archive)?;

    let database_path = root.path().join("shared.sqlite");
    let database = Database::new(SqliteStore::open(&database_path).await?);
    let session = database
        .create_session(SessionRecord {
            workspace_id: first.id.clone(),
            first_thread: ThreadRecord {
                parent_thread_id: None,
                harness_type: HarnessType::OpenCode,
                harness_thread_id: "native".into(),
            },
        })
        .await?;
    let first_thread = session.threads().await?.remove(0);
    let second_thread = invocations::thread(&database, &second.id).await?;
    let read = || {
        WorkspaceOperation::ReadFile(ReadFile {
            path: "/workspace/input.txt".into(),
            options: Default::default(),
        })
    };
    let invocation = first_thread
        .insert_tool_invocation(
            ToolInvocationInput {
                call_id: "read-call".into(),
                message_id: "message".into(),
                tool: "read".into(),
                origin: json!({"type": "local"}),
                args: json!({"filePath": "/workspace/input.txt"}),
            },
            ToolInvocationStart::Prepared(ToolInvocationPreparation::Workspace {
                operation: read(),
            }),
        )
        .await?;

    proxy.hint(&first.id, WorkspaceHint::TurnStarted).await?;
    proxy.hint(&first.id, WorkspaceHint::TurnFinished).await?;
    assert!(matches!(
        database.workspace(&first.id).await?.unwrap().record().state,
        WorkspaceState::Swapped
    ));
    proxy.hint(&first.id, WorkspaceHint::TurnStarted).await?;
    assert_eq!(
        database.workspace(&first.id).await?.unwrap().record().state,
        WorkspaceState::Live
    );

    for missing_link in [serde_json::to_value(read())?, {
        let mut body = serde_json::to_value(read())?;
        body["invocation_id"] = serde_json::Value::Null;
        body
    }] {
        assert_eq!(
            reqwest::Client::new()
                .post(format!("{url}/workspaces/{}/execute", first.id))
                .json(&missing_link)
                .send()
                .await?
                .status(),
            422
        );
    }

    let (a, b) = tokio::try_join!(
        proxy.execute(
            &first.id,
            WorkspaceRequest {
                operation: read(),
                invocation_id: invocation.id.clone()
            }
        ),
        proxy.execute(
            &second.id,
            invocations::request(&second_thread, read()).await?
        )
    )?;
    assert_eq!(a.output, "remote result");
    assert_eq!(b.output, "remote result");
    let write = WorkspaceOperation::WriteFile(WriteFile {
        path: "/workspace/first-only.txt".into(),
        content: "first".into(),
        options: Default::default(),
    });
    proxy
        .execute(&first.id, invocations::request(&first_thread, write).await?)
        .await?;
    proxy.hint(&first.id, WorkspaceHint::TurnFinished).await?;
    assert_eq!(proxy.metadata(&first.id).await?.directory, "/workspace");
    proxy.close_workspace(&first.id).await?;
    proxy.close_workspace(&first.id).await?;
    assert!(
        proxy
            .execute(
                &first.id,
                invocations::request(&first_thread, read()).await?
            )
            .await
            .unwrap_err()
            .to_string()
            .contains("Unknown workspace")
    );
    assert_eq!(proxy.metadata(&second.id).await?.platform, "linux");
    let first_only = WorkspaceOperation::ReadFile(ReadFile {
        path: "/workspace/first-only.txt".into(),
        options: Default::default(),
    });
    assert!(
        proxy
            .execute(
                &second.id,
                invocations::request(&second_thread, first_only).await?
            )
            .await
            .is_err(),
        "Workspaces must not share files"
    );
    proxy.close_workspace(&second.id).await?;

    // A coordinator connection sees the worker's workspace rows and tool history.
    let calls = inspect::tool_calls(&database_path, &second.id)?;
    assert_eq!(calls.len(), 2);
    assert_eq!((calls[0].number, calls[1].number), (1, 2));
    let invocations = inspect::tool_invocations(&database_path, second_thread.id())?;
    assert!(calls.iter().all(|call| {
        invocations
            .iter()
            .any(|invocation| invocation.id == call.invocation_id)
    }));
    let linked = inspect::tool_calls(&database_path, &first.id)?;
    assert_eq!(linked[0].invocation_id, invocation.id);
    for (id, through) in [(&first.id, Some(linked.len() as u64)), (&second.id, None)] {
        let checkpoint = database
            .workspace(id)
            .await?
            .context("Workspace missing")?
            .checkpoint()
            .await?;
        assert_eq!(checkpoint.map(|checkpoint| checkpoint.through), through);
    }
    assert!(
        !root
            .path()
            .join("remote/workspaces/workspace-tools.sqlite")
            .exists()
    );

    let client = reqwest::Client::new();
    assert_eq!(
        client
            .post(format!("{url}/workspaces"))
            .body("bad")
            .send()
            .await?
            .status(),
        415
    );
    assert_eq!(
        client
            .post(format!("{url}/workspaces"))
            .header("content-type", "application/gzip")
            .body("")
            .send()
            .await?
            .status(),
        400
    );
    for invalid_operation in [
        json!({"tool": "noop"}),
        json!({"tool": "sub_agent", "args": {"operation": "create"}}),
    ] {
        assert_eq!(
            client
                .post(format!("{url}/workspaces/missing/execute"))
                .json(&invalid_operation)
                .send()
                .await?
                .status(),
            422
        );
    }
    server.kill().await?;
    Ok(())
}

#[test]
fn rejects_non_http_and_ambiguous_base_urls() {
    for url in [
        "file:///tmp/workspaces",
        "http://localhost/?query=1",
        "http://localhost/#fragment",
    ] {
        assert!(ProxyWorkspaceManager::new(url.parse().unwrap()).is_err());
    }
}

#[tokio::test]
#[ignore = "requires patched OpenCode, compiled plugin, QEMU, and HAAS_QEMU_IMAGE"]
async fn harness_and_session_manager_share_remote_workspace_routing() -> Result<()> {
    let env = support::Environment::start_remote(vec![
        support::Step::Tool {
            name: "read",
            args: json!({"filePath": "/workspace/input.txt"}),
        },
        support::Step::Text("Read the remote file."),
    ])
    .await?;
    let session = env.create_session().await?;
    env.run_turn(&session.thread_id, "Read /workspace/input.txt")
        .await?;
    {
        let requests = env.model.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert!(requests.iter().all(|(id, _)| id == &session.session_id));
        assert!(
            requests[1].1["messages"]
                .as_array()
                .unwrap()
                .iter()
                .any(|message| {
                    message["role"] == "tool"
                        && message["content"]
                            .to_string()
                            .contains("Hello from workspace")
                })
        );
    }

    let record = env
        .database
        .session(&session.session_id)
        .await?
        .unwrap()
        .record()
        .clone();
    assert!(
        env.archive
            .with_file_name("workspaces")
            .join(&record.workspace_id)
            .is_dir()
    );
    env.delete_session(&session.session_id).await?;
    assert!(env.workspaces.metadata(&record.workspace_id).await.is_err());
    Ok(())
}

#[tokio::test]
#[ignore = "requires patched OpenCode, compiled plugin, QEMU, and HAAS_QEMU_IMAGE"]
async fn native_todos_are_persisted_after_passthrough() -> Result<()> {
    let env = support::Environment::start_remote(vec![
            support::Step::Tool {
                name: "todowrite",
                args: json!({"todos": [{"content": "Track native todo", "status": "in_progress", "priority": "high"}]}),
            },
            support::Step::Text("Todo saved."),
    ])
    .await?;
    let session = env.create_session().await?;
    env.run_turn(&session.thread_id, "Track a todo").await?;
    {
        let requests = env.model.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert!(requests.iter().all(|(id, _)| id == &session.session_id));
        assert!(
            requests[1].1["messages"]
                .as_array()
                .unwrap()
                .iter()
                .any(|message| {
                    message["role"] == "tool"
                        && message["content"].to_string().contains("Track native todo")
                })
        );
    }

    let thread = env.database.thread(&session.thread_id).await?.unwrap();
    let invocations = inspect::tool_invocations(&env.database_path, thread.id())?;
    assert_eq!(invocations.len(), 1);
    assert_eq!(invocations[0].input.tool, "todowrite");
    assert!(
        matches!(invocations[0].outcome, Some(haas::database::ToolInvocationOutcome::Completed { ref response }) if response == &json!({"disposition":"passthrough"}))
    );
    let history = thread.events(0, 10_000).await?;
    let update = history
        .iter()
        .find(|event| event.data["type"] == "todo.updated")
        .context("Native todo update missing from persistent log")?;
    assert_eq!(
        update.data["properties"]["todos"],
        json!([{"content": "Track native todo", "status": "in_progress", "priority": "high"}])
    );

    let record = env
        .database
        .session(&session.session_id)
        .await?
        .unwrap()
        .record()
        .clone();
    assert!(
        env.archive
            .with_file_name("workspaces")
            .join(&record.workspace_id)
            .is_dir()
    );
    assert!(
        inspect::tool_calls(&env.database_path, &record.workspace_id)?.is_empty(),
        "Passthrough must not execute any guest command"
    );
    env.delete_session(&session.session_id).await?;
    assert!(env.workspaces.metadata(&record.workspace_id).await.is_err());
    Ok(())
}
