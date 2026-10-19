//! Rows the Rust integration test crates create through the public database API: a workspace
//! with one thread, the thread that holds, and a harness request entry. Each crate includes this
//! file as a module; start at [`workspace_thread`].

use anyhow::Result;
use haas::{
    database::{
        Consistency, Database, Keyed, ModelCaller, NewEntry, NewThread, Target, ThreadId,
        ThreadMetadata, WorkspaceId,
    },
    harness::HarnessType,
    workspace::vm::DeviceConfig,
};
use serde_json::{Value, json};

/// A new workspace with `archive` and `consistency`, and a thread on it.
pub(super) async fn workspace_thread(
    database: &Database,
    archive: Option<&str>,
    consistency: Consistency,
) -> Result<(WorkspaceId, ThreadId)> {
    let created = database
        .create_workspace(
            archive,
            None,
            &DeviceConfig::default(),
            None,
            consistency,
            None,
        )
        .await?;
    let Keyed::Created(workspace) = created else {
        panic!("a workspace without a key is always created");
    };
    let Some(Keyed::Created(thread)) = database
        .create_thread(&new_thread(workspace, None), None)
        .await?
    else {
        panic!("a thread on a live workspace is created");
    };

    Ok((workspace, thread))
}

/// An OpenCode thread on `workspace` whose client answers its model calls.
pub(super) fn new_thread(workspace: WorkspaceId, parent: Option<ThreadId>) -> NewThread {
    NewThread {
        parent_thread_id: parent,
        workspace_id: workspace,
        harness: HarnessType::OpenCode,
        system_prompt: Some("Answer briefly.".into()),
        available_tools: json!([{ "name": "echo" }]),
        metadata: ThreadMetadata {
            model: "gpt-5".into(),
            name: None,
            agent: None,
            reasoning_effort: None,
            forked_through: None,
            depth: 0,
            model_calls: ModelCaller::Client,
        },
    }
}

pub(super) fn request(target: Target, data: Value) -> NewEntry {
    NewEntry::Request { target, data }
}
