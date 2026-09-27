#[path = "autogen/support/inspect.rs"]
mod inspect;
#[allow(dead_code)]
#[path = "autogen/support/server.rs"]
mod server;
#[path = "autogen/support/sse.rs"]
mod sse;
#[path = "autogen/support/end_to_end.rs"]
#[allow(dead_code)]
mod support;

use anyhow::{Context, Result};
use haas::harness::{Event, ToolInvocationOutcome};
use serde_json::json;
use support::{Environment, Step};

/// Real OpenCode parent/child loops and Haas routing over a QEMU workspace, with a mock LLM.
/// Run with HAAS_QEMU_IMAGE set and QEMU on PATH: cargo test --test subagent -- --ignored
#[tokio::test]
#[ignore = "requires patched OpenCode, compiled plugin, QEMU, and HAAS_QEMU_IMAGE; no paid LLM calls"]
async fn child_uses_shared_workspace_and_returns_to_parent() -> Result<()> {
    let env = Environment::start(vec![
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
    ])
    .await?;

    let created = env.create_session().await?;
    env.run_turn(
        &created.thread_id,
        "Delegate inspection of input.txt and summarize the result. Parent-only context: secret-parent-marker.",
    )
    .await?;

    let mut session = env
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
    let parent_events = parent.events(0, 1000).await?;
    let requested: Vec<_> = parent_events
        .iter()
        .filter_map(|record| match &record.event {
            Some(Event::ToolRequested { tool, args, .. }) => Some((tool, args)),
            _ => None,
        })
        .collect();
    assert_eq!(requested.len(), 1);
    assert_eq!(requested[0].0, "task");
    assert_eq!(requested[0].1["subagent_type"], "explore");
    assert!(
        requested[0].1.get("model").is_none(),
        "Keep native arguments before plugin model resolution"
    );
    assert!(parent_events.iter().any(|record| matches!(
        record.event,
        Some(Event::ToolFinished {
            outcome: ToolInvocationOutcome::Completed { .. },
            ..
        })
    )));
    let child_events = child.events(0, 1000).await?;
    let child_log = serde_json::to_string(
        &child_events
            .iter()
            .map(|record| (&record.event, &record.native))
            .collect::<Vec<_>>(),
    )?;
    assert!(child_log.contains("The child found Hello from workspace on one line."));
    assert!(child_log.contains("wc -l input.txt"));
    assert!(!child_log.contains("secret-parent-marker"));
    let workspace = env
        .database
        .workspace(&session.record().workspace_id)
        .await?
        .context("Missing workspace")?;
    let calls = inspect::tool_calls(&env.database_path, workspace.id())?;
    let child_requests = child_events
        .iter()
        .filter(|record| matches!(record.event, Some(Event::ToolRequested { .. })))
        .count();
    assert_eq!(child_requests, 2);
    for call in &calls {
        assert!(call.invocation_id.starts_with(&format!("{}/", child.id())));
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

    env.delete_session(&created.session_id).await?;
    session.refresh().await?;
    assert!(session.record().closed);
    Ok(())
}
