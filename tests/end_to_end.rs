#[path = "autogen/support/invocations.rs"]
mod invocations;

#[path = "autogen/support/sse.rs"]
mod sse;

#[path = "autogen/support/end_to_end.rs"]
mod support;

#[path = "autogen/support/scripted.rs"]
mod scripted;

use std::{sync::Arc, time::Duration};

use anyhow::{Context, Result};
use futures_util::StreamExt;
use haas::{
    database::{Database, SqliteStore},
    harness::{Event, EventBatch, TextUpdate, TurnOutcome},
    session::SessionCreated,
    tools::{ReadFile, WorkspaceOperation},
    workspace::{Vm, WorkspaceManager, scripted::ScriptedVm},
};
use serde_json::json;
use support::{Environment, Step};

/// Real OpenCode → HTTP tool router → QEMU SSH, with only the LLM mocked.
/// Run with HAAS_QEMU_IMAGE set and QEMU on PATH: cargo test --test end_to_end -- --ignored --nocapture
#[tokio::test]
#[ignore = "requires patched OpenCode, compiled plugin, QEMU, and HAAS_QEMU_IMAGE; no paid LLM calls"]
async fn one_session_executes_tools_and_persists_events() -> Result<()> {
    exercise(Environment::start(model_steps()).await?).await
}

/// Real OpenCode and HTTP/database paths, with scripted VM operations and a mock LLM.
/// No QEMU or guest image required.
#[tokio::test]
#[ignore = "requires patched OpenCode and compiled plugin; no QEMU or paid LLM calls"]
async fn scripted_session_executes_tools_and_persists_events() -> Result<()> {
    let env = Environment::<ScriptedVm>::start_with(model_steps(), |archive| {
        scripted::workspace(
            archive,
            vec![
                scripted::exec(
                    "cd '/workspace' && sh -c 'cat input.txt'",
                    b"",
                    "Hello from workspace\n",
                ),
                scripted::exec(
                    "mkdir -p '/workspace/results' && cat > '/workspace/results/output.txt'",
                    b"Hello from workspace, written through OpenCode!\n",
                    "",
                ),
                scripted::exec(
                    "sed -n '1,2000p' < '/workspace/results/output.txt'",
                    b"",
                    "Hello from workspace, written through OpenCode!\n",
                ),
                scripted::exec(
                    "cat < '/workspace/results/output.txt'",
                    b"",
                    "Hello from workspace, written through OpenCode!\n",
                ),
            ],
            5, // One explicit metadata read plus four model requests.
        )
    })
    .await?;
    exercise(env).await
}

fn model_steps() -> Vec<Step> {
    vec![
        Step::Tool {
            name: "bash",
            args: json!({"command": "cat input.txt", "description": "Read the input file", "workdir": "/workspace"}),
        },
        Step::Tool {
            name: "write",
            args: json!({"filePath": "/workspace/results/output.txt", "content": "Hello from workspace, written through OpenCode!\n"}),
        },
        Step::Tool {
            name: "read",
            args: json!({"filePath": "/workspace/results/output.txt"}),
        },
        Step::Text("Finished writing and reading the file."),
    ]
}

async fn exercise<V: Vm + 'static>(env: Environment<V>) -> Result<()> {
    let client = reqwest::Client::new();
    let created = client
        .post(format!("{}/sessions?harness=opencode", env.service_url))
        .header("content-type", "application/gzip")
        .body(tokio::fs::read(&env.archive).await?)
        .send()
        .await?
        .error_for_status()?
        .json::<SessionCreated>()
        .await?;
    let session_id = created.session_id;
    let session = env
        .database
        .session(&session_id)
        .await?
        .context("Session missing")?;
    let workspace_id = session
        .record()
        .await?
        .context("Session record missing")?
        .workspace_id;
    let metadata = env.workspaces.metadata(&workspace_id).await?;
    assert_eq!(metadata.directory, "/workspace");
    assert_eq!(metadata.worktree, "/workspace");
    assert_eq!(metadata.platform, "linux");
    assert!(!metadata.is_git_repo);
    let host_date = tokio::process::Command::new("date")
        .args(["-u", "+%Y-%m-%d"])
        .output()
        .await?;
    assert_eq!(metadata.date, String::from_utf8(host_date.stdout)?.trim());

    let thread = env
        .database
        .thread(&created.thread_id)
        .await?
        .context("Thread missing")?;
    let native_id = thread
        .record()
        .await?
        .context("Thread missing")?
        .harness_thread_id;
    let response = client
        .get(format!(
            "{}/threads/{}/events?after=0",
            env.service_url,
            thread.id()
        ))
        .send()
        .await?
        .error_for_status()?;
    let mut listener = Box::pin(sse::events(response));
    let accepted = client.post(format!("{}/threads/{}/messages", env.service_url, thread.id()))
        .json(&json!({"message":"Read input.txt using bash, write a greeting into results/output.txt, then read it back."}))
        .send().await?;
    assert_eq!(accepted.status(), 202);

    let mut saw_reply = false;
    tokio::time::timeout(Duration::from_secs(90), async {
        loop {
            let event = listener
                .next()
                .await
                .context("SSE stream ended before completion")??;
            assert_eq!(event.event, "events", "{}", event.data);
            let batch: EventBatch = serde_json::from_str(&event.data)?;
            assert_eq!(event.id, batch.cursor.to_string());
            // A delivered batch must already have a corresponding committed raw event.
            assert_eq!(
                thread.events(batch.cursor - 1, 1).await?[0].cursor,
                batch.cursor
            );
            for event in batch.events {
                match event {
                    Event::ContentUpdated {
                        update: TextUpdate::Delta(text) | TextUpdate::Snapshot(text),
                        ..
                    } => {
                        saw_reply |= text.contains("Finished writing and reading the file.");
                    }
                    Event::TurnFinished {
                        outcome: TurnOutcome::Completed,
                        ..
                    } => return Ok::<_, anyhow::Error>(()),
                    Event::TurnFinished { outcome, .. } => {
                        anyhow::bail!("Turn failed: {outcome:?}")
                    }
                    _ => {}
                }
            }
        }
    })
    .await??;
    assert!(saw_reply);
    drop(listener);

    // The model received real tool results, and each request carried our session ID.
    {
        let requests = env.model.requests.lock().unwrap();
        assert_eq!(requests.len(), 4);
        assert!(requests.iter().all(|(id, _)| id == &session_id));
        for (request, call_id, expected) in [
            (1, "call_0", "Hello from workspace"),
            (2, "call_1", ""),
            (
                3,
                "call_2",
                "Hello from workspace, written through OpenCode!",
            ),
        ] {
            let result = requests[request].1["messages"]
                .as_array()
                .unwrap()
                .iter()
                .find(|message| message["role"] == "tool" && message["tool_call_id"] == call_id)
                .context("Model did not receive the expected tool result")?;
            assert!(result["content"].to_string().contains(expected), "{result}");
        }
    }

    let read = WorkspaceOperation::ReadFile(ReadFile {
        path: "/workspace/results/output.txt".into(),
        options: Default::default(),
    });
    assert_eq!(
        env.workspaces
            .execute(
                &workspace_id,
                invocations::request(&thread, read.clone()).await?
            )
            .await?
            .output,
        "Hello from workspace, written through OpenCode!\n"
    );

    assert_eq!(
        client
            .delete(format!("{}/sessions/{session_id}", env.service_url))
            .send()
            .await?
            .status(),
        204
    );
    assert!(
        env.workspaces
            .execute(&workspace_id, invocations::request(&thread, read).await?)
            .await
            .is_err()
    );
    assert_eq!(
        reqwest::get(format!("{}/session/{native_id}", env.harness_url))
            .await?
            .status(),
        404
    );

    // Read history through a fresh SQLite connection after teardown.
    let reopened = Database::new(Arc::new(SqliteStore::open(&env.database_path).await?));
    let persisted = reopened
        .thread(thread.id())
        .await?
        .context("Thread history missing")?;
    let persisted_session = reopened
        .session(&persisted.record().await?.unwrap().session_id)
        .await?
        .context("Session missing")?;
    assert!(persisted_session.record().await?.unwrap().closed);
    let events = persisted.events(0, 10_000).await?;
    for tool in ["bash", "write", "read"] {
        assert!(
            events.iter().any(|event| {
                let part = &event.data["properties"]["part"];
                part["type"] == "tool"
                    && part["tool"] == tool
                    && part["state"]["status"] == "completed"
            }),
            "Missing persisted successful {tool} call"
        );
    }

    Ok(())
}
