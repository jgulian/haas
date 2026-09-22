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

/// A persisted session, including its database-generated identity.
#[derive(Debug, Clone)]
pub struct StoredSessionRecord {
    pub id: SessionId,
    pub workspace_id: WorkspaceId,
}

/// Session creation input; the initial thread is required.
#[derive(Debug, Clone)]
pub struct SessionRecord {
    pub workspace_id: WorkspaceId,
    pub first_thread: ThreadRecord,
}

/// Thread creation input; the database assigns its identity and initial status.
#[derive(Debug, Clone)]
pub struct ThreadRecord {
    /// Database identity of the thread that created this thread, when it is a child.
    pub parent_thread_id: Option<ThreadId>,
    pub harness_type: HarnessType,
    pub harness_thread_id: String,
}

/// A persisted thread, including its database identity, session, and current status.
#[derive(Debug, Clone)]
pub struct StoredThreadRecord {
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
    pub invocation_id: String,
    pub workspace_id: WorkspaceId,
    pub number: u64,
    pub call: WorkspaceOperation,
    pub analysis: WorkspaceOperationAnalysis,
    /// True only after execution returned a successful `ToolOutput`.
    pub committed: bool,
}

/// Original harness request, preserved alongside preparation before execution.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ToolInvocationInput {
    pub call_id: String,
    pub message_id: String,
    pub tool: String,
    pub origin: Value,
    pub args: Value,
}

/// Preparation never overwrites the native request. Workspace analysis lives in
/// the linked worker operation record and remains informational.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "owner", rename_all = "snake_case")]
pub enum ToolInvocationPreparation {
    Workspace {
        operation: WorkspaceOperation,
    },
    Subagent,
    Harness {
        metadata: Value,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum ToolInvocationOutcome {
    Completed {
        response: Value,
    },
    Failed {
        http_status: u16,
        error: String,
    },
}

/// An invocation is inserted ready to dispatch or already rejected.
#[derive(Clone, Debug)]
pub enum ToolInvocationStart {
    Prepared(ToolInvocationPreparation),
    Rejected { http_status: u16, error: String },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ToolInvocationRecord {
    pub id: String,
    pub thread_id: ThreadId,
    pub input: ToolInvocationInput,
    pub preparation: Option<ToolInvocationPreparation>,
    pub outcome: Option<ToolInvocationOutcome>,
}
