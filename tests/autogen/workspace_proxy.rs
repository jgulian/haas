#[path = "support/invocations.rs"]
mod invocations;

#[path = "support/sse_parser.rs"]
mod sse;

#[path = "support/scripted.rs"]
mod scripted;

use std::{process::Stdio, time::Duration};

use anyhow::{Context, Result};
use haas::{
    database::{
        Database, SessionRecord, SqliteStore, ThreadRecord, ToolInvocationInput,
        ToolInvocationPreparation, ToolInvocationStart, WorkspaceState,
    },
    harness::{Event, EventBatch, HarnessType, TurnOutcome},
    session::SessionCreated,
    tools::{ReadFile, WorkspaceOperation},
    workspace::{
        WorkspaceData, WorkspaceHint, WorkspaceManager, WorkspaceRequest,
        remote::proxy::ProxyWorkspaceManager, scripted::ScriptedVm,
    },
};
use serde_json::json;
use tokio::io::{AsyncBufReadExt, BufReader};

#[tokio::test]
async fn workspace_binary_routes_independent_workspaces() -> Result<()> {
    let root = tempfile::tempdir()?;
    let archive = root.path().join("archive.tar.gz");
    std::fs::write(&archive, b"archive bytes sent over HTTP")?;
    let config = scripted::workspace(
        &archive,
        vec![scripted::exec(
            "cat < '/workspace/input.txt'",
            b"",
            "remote result",
        )],
        1,
    )?;
    let scenario = root.path().join("scenario.json");
    std::fs::write(&scenario, config.vm.to_json()?)?;

    let mut server = tokio::process::Command::new(env!("CARGO_BIN_EXE_workspace-server"))
        .current_dir(root.path())
        .env("HAAS_STATE_DIR", root.path().join("remote"))
        .env("HAAS_DATABASE", root.path().join("shared.sqlite"))
        .env("HAAS_VM_SCENARIO", scenario)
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
    let url = line
        .strip_prefix("Haas workspace server listening on ")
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

    let database = Database::new(std::sync::Arc::new(
        SqliteStore::open(root.path().join("shared.sqlite")).await?,
    ));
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
        database
            .workspace(&first.id)
            .await?
            .unwrap()
            .record()
            .await?
            .unwrap()
            .state,
        WorkspaceState::Swapped { .. }
    ));
    proxy.hint(&first.id, WorkspaceHint::TurnStarted).await?;
    assert_eq!(
        database
            .workspace(&first.id)
            .await?
            .unwrap()
            .record()
            .await?
            .unwrap()
            .state,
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
    assert!(
        proxy
            .execute(
                &second.id,
                invocations::request(&second_thread, read()).await?
            )
            .await
            .is_err(),
        "Consumed script must not replay"
    );
    proxy.close_workspace(&second.id).await?;

    // A coordinator connection sees the worker's workspace rows and tool history.
    let calls = database
        .workspace(&second.id)
        .await?
        .unwrap()
        .tool_calls(0, 10)
        .await?;
    assert_eq!(calls.len(), 2);
    assert_eq!((calls[0].number, calls[1].number), (1, 2));
    let invocations = second_thread.tool_invocations().await?;
    assert!(calls.iter().all(|call| {
        invocations
            .iter()
            .any(|invocation| invocation.id == call.invocation_id)
    }));
    let linked = database
        .workspace(&first.id)
        .await?
        .unwrap()
        .tool_calls(0, 10)
        .await?;
    assert_eq!(linked[0].invocation_id, invocation.id);
    assert!(calls[0].committed);
    assert!(!calls[1].committed);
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

#[allow(dead_code)]
#[path = "support/end_to_end.rs"]
mod support;

#[tokio::test]
#[ignore = "requires patched OpenCode and compiled plugin; no QEMU"]
async fn harness_and_session_manager_share_remote_workspace_routing() -> Result<()> {
    let env = support::Environment::<ScriptedVm>::start_remote(
        vec![
            support::Step::Tool {
                name: "read",
                args: json!({"filePath": "/workspace/input.txt"}),
            },
            support::Step::Text("Read the remote file."),
        ],
        |archive| {
            scripted::workspace(
                archive,
                vec![scripted::exec(
                    "sed -n '1,2000p' < '/workspace/input.txt'",
                    b"",
                    "remote result",
                )],
                4,
            )
        },
    )
    .await?;
    let client = reqwest::Client::new();
    let session: SessionCreated = client
        .post(format!("{}/sessions?harness=opencode", env.service_url))
        .header("content-type", "application/gzip")
        .body(tokio::fs::read(&env.archive).await?)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    client
        .post(format!(
            "{}/threads/{}/messages",
            env.service_url, session.thread_id
        ))
        .json(&json!({"message": "Read /workspace/input.txt"}))
        .send()
        .await?
        .error_for_status()?;
    let response = client
        .get(format!(
            "{}/threads/{}/events",
            env.service_url, session.thread_id
        ))
        .send()
        .await?
        .error_for_status()?;
    let mut events = sse::SseReader::new(response)?;
    tokio::time::timeout(Duration::from_secs(45), async {
        loop {
            let batch: EventBatch = serde_json::from_str(&events.next().await?)?;
            for event in batch.events {
                if let Event::TurnFinished { outcome, .. } = event {
                    anyhow::ensure!(
                        matches!(outcome, TurnOutcome::Completed),
                        "Turn failed: {outcome:?}"
                    );
                    return Ok::<_, anyhow::Error>(());
                }
            }
        }
    })
    .await??;
    drop(events);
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
                        && message["content"].to_string().contains("remote result")
                })
        );
    }

    let record = env
        .database
        .session(&session.session_id)
        .await?
        .unwrap()
        .record()
        .await?
        .unwrap();
    assert!(
        env.archive
            .with_file_name("workspaces")
            .join(&record.workspace_id)
            .is_dir()
    );
    client
        .delete(format!(
            "{}/sessions/{}",
            env.service_url, session.session_id
        ))
        .send()
        .await?
        .error_for_status()?;
    assert!(env.workspaces.metadata(&record.workspace_id).await.is_err());
    Ok(())
}

#[tokio::test]
#[ignore = "requires patched OpenCode and compiled plugin; no QEMU"]
async fn native_todos_are_persisted_after_passthrough() -> Result<()> {
    let env = support::Environment::<ScriptedVm>::start_remote(
        vec![
            support::Step::Tool {
                name: "todowrite",
                args: json!({"todos": [{"content": "Track native todo", "status": "in_progress", "priority": "high"}]}),
            },
            support::Step::Text("Todo saved."),
        ],
        |archive| {
            scripted::workspace(
                archive,
                vec![], // Passthrough must not execute any guest command.
                4,
            )
        },
    )
    .await?;
    let client = reqwest::Client::new();
    let session: SessionCreated = client
        .post(format!("{}/sessions?harness=opencode", env.service_url))
        .header("content-type", "application/gzip")
        .body(tokio::fs::read(&env.archive).await?)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    client
        .post(format!(
            "{}/threads/{}/messages",
            env.service_url, session.thread_id
        ))
        .json(&json!({"message": "Track a todo"}))
        .send()
        .await?
        .error_for_status()?;
    let response = client
        .get(format!(
            "{}/threads/{}/events",
            env.service_url, session.thread_id
        ))
        .send()
        .await?
        .error_for_status()?;
    let mut events = sse::SseReader::new(response)?;
    tokio::time::timeout(Duration::from_secs(45), async {
        loop {
            let batch: EventBatch = serde_json::from_str(&events.next().await?)?;
            for event in batch.events {
                if let Event::TurnFinished { outcome, .. } = event {
                    anyhow::ensure!(
                        matches!(outcome, TurnOutcome::Completed),
                        "Turn failed: {outcome:?}"
                    );
                    return Ok::<_, anyhow::Error>(());
                }
            }
        }
    })
    .await??;
    drop(events);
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
    let invocations = thread.tool_invocations().await?;
    assert_eq!(invocations.len(), 1);
    assert_eq!(invocations[0].input.tool, "todowrite");
    assert!(
        matches!(invocations[0].outcome, Some(haas::database::ToolInvocationOutcome::Completed { ref response }) if response == &json!({"disposition":"passthrough"}))
    );
    let native_id = thread.record().await?.unwrap().harness_thread_id;
    let todos: serde_json::Value = client
        .get(format!("{}/session/{native_id}/todo", env.harness_url))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(
        todos,
        json!([{"content": "Track native todo", "status": "in_progress", "priority": "high"}])
    );
    let history = thread.events(0, 10_000).await?;
    let update = history
        .iter()
        .find(|event| event.data["type"] == "todo.updated")
        .context("Native todo update missing from persistent log")?;
    assert_eq!(update.data["properties"]["todos"], todos);

    let record = env
        .database
        .session(&session.session_id)
        .await?
        .unwrap()
        .record()
        .await?
        .unwrap();
    assert!(
        env.archive
            .with_file_name("workspaces")
            .join(&record.workspace_id)
            .is_dir()
    );
    client
        .delete(format!(
            "{}/sessions/{}",
            env.service_url, session.session_id
        ))
        .send()
        .await?
        .error_for_status()?;
    assert!(env.workspaces.metadata(&record.workspace_id).await.is_err());
    Ok(())
}
