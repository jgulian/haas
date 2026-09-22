use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::Result;
use haas::{
    database::{
        Database, SessionRecord, Thread, ThreadRecord, ToolInvocationInput,
        ToolInvocationPreparation, ToolInvocationStart,
    },
    harness::HarnessType,
    tools::WorkspaceOperation,
    workspace::WorkspaceRequest,
};
use serde_json::json;

#[allow(dead_code)]
pub(super) async fn thread(database: &Database, workspace_id: &str) -> Result<Thread> {
    let session = database
        .create_session(SessionRecord {
            workspace_id: workspace_id.into(),
            first_thread: ThreadRecord {
                parent_thread_id: None,
                harness_type: HarnessType::OpenCode,
                harness_thread_id: "test-native".into(),
            },
        })
        .await?;
    Ok(session.threads().await?.remove(0))
}

pub(super) async fn request(
    thread: &Thread,
    operation: WorkspaceOperation,
) -> Result<WorkspaceRequest> {
    static NEXT_CALL: AtomicU64 = AtomicU64::new(0);
    let native = serde_json::to_value(&operation)?;
    let invocation = thread
        .insert_tool_invocation(
            ToolInvocationInput {
                call_id: format!("test-call-{}", NEXT_CALL.fetch_add(1, Ordering::Relaxed)),
                message_id: "test-message".into(),
                tool: native["tool"].as_str().unwrap().into(),
                origin: json!({"type": "local"}),
                args: native["args"].clone(),
            },
            ToolInvocationStart::Prepared(ToolInvocationPreparation::Workspace {
                operation: operation.clone(),
            }),
        )
        .await?;
    Ok(WorkspaceRequest {
        operation,
        invocation_id: invocation.id,
    })
}
