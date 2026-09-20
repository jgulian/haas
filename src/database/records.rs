use std::path::PathBuf;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    harness::HarnessType,
    tools::{WorkspaceOperation, WorkspaceOperationAnalysis},
};

pub type SessionId = String;

/// Database identity; distinct from the harness's native thread ID.
pub type ThreadId = String;
pub type WorkspaceId = String;
pub type EventCursor = u64;

#[derive(Debug, Clone)]
pub struct SessionRecord {
    pub id: SessionId,
    pub workspace_id: WorkspaceId,
}

/// The initial thread is required so a session cannot start without one.
#[derive(Debug, Clone)]
pub struct NewSession {
    pub workspace_id: WorkspaceId,
    pub first_thread: ThreadInsert,
}

#[derive(Debug, Clone)]
pub struct ThreadInsert {
    /// Database identity of the thread that created this thread, when it is a child.
    pub parent_thread_id: Option<ThreadId>,
    pub harness_type: HarnessType,
    pub harness_thread_id: String,
}

#[derive(Debug, Clone)]
pub struct ThreadRecord {
    pub id: ThreadId,
    pub session_id: SessionId,
    pub parent_thread_id: Option<ThreadId>,
    pub harness_type: HarnessType,
    pub harness_thread_id: String,
    pub status: ThreadStatus,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ThreadStatus {
    Active,
    Inactive,
    Failed,
}

#[derive(Debug, Clone)]
pub struct EventRecord {
    pub thread_id: ThreadId,
    pub cursor: EventCursor,
    /// Native harness JSON. Resolve its format through the thread's harness_type.
    pub data: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceRecord {
    /// Identity supplied by the workspace manager.
    pub id: WorkspaceId,
    pub state: WorkspaceState,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum WorkspaceState {
    Live,
    Swapped { path: PathBuf },
}

/// A tool's identity is (workspace_id, number); numbering starts at one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceToolCall {
    pub workspace_id: WorkspaceId,
    pub number: u64,
    pub call: WorkspaceOperation,
    pub analysis: WorkspaceOperationAnalysis,
    /// True only after execution returned a successful `ToolOutput`.
    pub committed: bool,
}
