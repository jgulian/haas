#[path = "autogen/support/scripted.rs"]
mod scripted;
#[path = "autogen/support/sse.rs"]
mod sse;
#[path = "autogen/support/end_to_end.rs"]
#[allow(dead_code)]
mod support;

use anyhow::{Context, Result};
use futures_util::StreamExt;
use haas::{
    database::ThreadStatus,
    harness::{Event, EventBatch, TurnOutcome},
    session::SessionCreated,
    workspace::scripted::ScriptedVm,
};
use serde_json::json;
use std::time::Duration;
use support::{Environment, Step};

/// Real OpenCode parent/child loops and Haas routing, with a mock LLM and scripted VM.
#[tokio::test]
#[ignore = "requires patched OpenCode and compiled plugin; no QEMU or paid LLM calls"]
async fn child_uses_shared_workspace_and_returns_to_parent() -> Result<()> {
    let env = Environment::<ScriptedVm>::start_with(
        vec![
            Step::Tool {
                name: "task",
                args: json!({
                    "description":"Inspect workspace", "subagent_type":"explore",
                    "prompt":"Read input.txt, then count its lines. Report what you found.",
                }),
            },
            Step::Tool {
                name: "read",
                args: json!({"filePath":"/workspace/input.txt"}),
            },
            Step::Tool {
                name: "bash",
                args: json!({"command":"wc -l input.txt", "description":"Count input lines"}),
            },
            Step::Text("The child found Hello from workspace on one line."),
            Step::Text("The child finished: the file contains one greeting line."),
        ],
        |archive| {
            scripted::workspace(
                archive,
                vec![
                    scripted::exec(
                        "sed -n '1,2000p' < '/workspace/input.txt'",
                        b"",
                        "Hello from workspace\n",
                    ),
                    scripted::exec(
                        "cd '/workspace' && sh -c 'wc -l input.txt'",
                        b"",
                        "1 input.txt\n",
                    ),
                ],
                5,
            )
        },
    )
    .await?;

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
    let response = client
        .get(format!(
            "{}/threads/{}/events",
            env.service_url, created.thread_id
        ))
        .send()
        .await?
        .error_for_status()?;
    let mut listener = Box::pin(sse::events(response));
    client.post(format!("{}/threads/{}/messages", env.service_url, created.thread_id))
        .json(&json!({"message":"Delegate inspection of input.txt and summarize the result. Parent-only context: secret-parent-marker."}))
        .send().await?.error_for_status()?;

    tokio::time::timeout(Duration::from_secs(90), async {
        while let Some(event) = listener.next().await {
            let event = event?;
            anyhow::ensure!(event.event == "events", "{}", event.data);
            let batch: EventBatch = serde_json::from_str(&event.data)?;
            for event in batch.events {
                if let Event::TurnFinished { outcome, .. } = event {
                    anyhow::ensure!(
                        outcome == TurnOutcome::Completed,
                        "Parent failed: {outcome:?}"
                    );
                    return Ok::<_, anyhow::Error>(());
                }
            }
        }
        anyhow::bail!("Parent event stream ended early")
    })
    .await??;

    let session = env
        .database
        .session(&created.session_id)
        .await?
        .context("Missing session")?;
    let threads = session.threads().await?;
    assert_eq!(threads.len(), 2, "Haas must register the child");
    let child = threads
        .iter()
        .find(|thread| thread.id() != created.thread_id)
        .unwrap();
    let parent = env.database.thread(&created.thread_id).await?.unwrap();
    let invocations = parent.tool_invocations().await?;
    assert_eq!(invocations.len(), 1);
    assert_eq!(invocations[0].input.tool, "task");
    assert_eq!(invocations[0].input.args["subagent_type"], "explore");
    assert!(
        invocations[0].input.args.get("model").is_none(),
        "Keep native arguments before plugin model resolution"
    );
    assert!(matches!(
        invocations[0].outcome,
        Some(haas::database::ToolInvocationOutcome::Completed { .. })
    ));
    let child_events = child.events(0, 1000).await?;
    let child_log = serde_json::to_string(
        &child_events
            .iter()
            .map(|event| &event.data)
            .collect::<Vec<_>>(),
    )?;
    assert!(child_log.contains("The child found Hello from workspace on one line."));
    assert!(child_log.contains("wc -l input.txt"));
    assert!(!child_log.contains("secret-parent-marker"));
    let workspace = session.workspace().await?.context("Missing workspace")?;
    let calls = workspace.tool_calls(0, 100).await?;
    let child_invocations = child.tool_invocations().await?;
    assert_eq!(child_invocations.len(), 2);
    for call in &calls {
        assert!(
            child_invocations
                .iter()
                .any(|invocation| invocation.id == call.invocation_id)
        );
    }
    assert_eq!(
        calls.len(),
        2,
        "Only the child's read and bash reach the workspace"
    );

    {
        let requests = env.model.requests.lock().unwrap();
        assert_eq!(requests.len(), 5);
        assert_eq!(requests[1].1["model"], "mock");
        assert!(
            requests[1].1["messages"]
                .to_string()
                .contains("You are a file search specialist")
        );
        assert!(
            requests
                .iter()
                .all(|(session, _)| session == &created.session_id)
        );
        assert!(
            !requests[1].1["messages"]
                .to_string()
                .contains("secret-parent-marker")
        );
        assert!(
            requests[2].1["messages"]
                .to_string()
                .contains("Hello from workspace")
        );
        assert!(
            requests[3].1["messages"]
                .to_string()
                .contains("1 input.txt")
        );
        let parent = requests[4].1["messages"].to_string();
        assert!(parent.contains("The child found Hello from workspace on one line."));
        assert!(
            parent.contains(child.id()),
            "Task result must identify the Haas child thread"
        );
        assert!(
            !parent.contains("wc -l input.txt"),
            "Child tool history stays in its own conversation"
        );
    }

    client
        .delete(format!(
            "{}/sessions/{}",
            env.service_url, created.session_id
        ))
        .send()
        .await?
        .error_for_status()?;
    for thread in threads {
        assert_eq!(
            thread.record().await?.unwrap().status,
            ThreadStatus::Inactive
        );
    }
    Ok(())
}
