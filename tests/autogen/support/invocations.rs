use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::Result;
use haas::{
    database::{Database, NewEvent, SessionRecord, Thread, ThreadRecord},
    harness::{Event, HarnessType, ToolInvocationPreparation},
    session::Consistency,
    tools::WorkspaceOperation,
    workspace::WorkspaceRequest,
};
use serde_json::json;

#[allow(dead_code)]
pub(super) async fn thread(database: &Database, workspace_id: &str) -> Result<Thread> {
    let session = database
        .create_session(SessionRecord {
            workspace_id: workspace_id.into(),
            consistency: Consistency::Interactive,
            tools: Vec::new(),
            first_thread: ThreadRecord {
                parent_thread_id: None,
                harness_type: HarnessType::OpenCode,
                harness_thread_id: "test-native".into(),
            },
        })
        .await?;
    Ok(session.threads().await?.remove(0))
}

/// Records the tool request in the thread's log, as the callback does before dispatch.
pub(super) async fn request(
    thread: &Thread,
    operation: WorkspaceOperation,
) -> Result<WorkspaceRequest> {
    static NEXT_CALL: AtomicU64 = AtomicU64::new(0);
    let native = serde_json::to_value(&operation)?;
    let requested = thread
        .append_events(vec![NewEvent {
            event: Some(Event::ToolRequested {
                call_id: format!("test-call-{}", NEXT_CALL.fetch_add(1, Ordering::Relaxed)),
                message_id: "test-message".into(),
                tool: native["tool"].as_str().unwrap().into(),
                origin: json!({"type": "local"}),
                args: native["args"].clone(),
                preparation: Some(ToolInvocationPreparation::Workspace {
                    operation: operation.clone(),
                }),
            }),
            native: None,
        }])
        .await?;
    Ok(WorkspaceRequest {
        operation,
        invocation_id: format!("{}/{}", thread.id(), requested[0].cursor),
    })
}
