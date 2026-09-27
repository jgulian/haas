use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    harness::{Event, HarnessType},
    session::{ClientTool, Consistency},
    tools::{WorkspaceOperation, WorkspaceOperationAnalysis},
    workspace::{CheckpointKind, CheckpointSlot},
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
    pub consistency: Consistency,
    pub tools: Vec<ClientTool>,
    pub closed: bool,
}

/// Session creation input; the initial thread is required.
#[derive(Debug, Clone)]
pub struct SessionRecord {
    pub workspace_id: WorkspaceId,
    pub consistency: Consistency,
    pub tools: Vec<ClientTool>,
    pub first_thread: ThreadRecord,
}

/// Thread creation input; the database assigns its identity.
#[derive(Debug, Clone)]
pub struct ThreadRecord {
    /// Database identity of the thread that created this thread, when it is a child.
    pub parent_thread_id: Option<ThreadId>,
    pub harness_type: HarnessType,
    pub harness_thread_id: String,
}

/// A persisted thread, including its database identity and session.
#[derive(Debug, Clone)]
pub struct StoredThreadRecord {
    pub id: ThreadId,
    pub session_id: SessionId,
    pub parent_thread_id: Option<ThreadId>,
    pub harness_type: HarnessType,
    pub harness_thread_id: String,
}

/// One row of a thread's log: a normalized event, the native payload it was decoded from, or both.
#[derive(Debug, Clone, PartialEq)]
pub struct EventRecord {
    pub thread_id: ThreadId,
    pub cursor: EventCursor,
    pub event: Option<Event>,
    pub native: Option<Value>,
}

/// A log row to append; at least one of `event` and `native` is set.
#[derive(Debug, Clone)]
pub struct NewEvent {
    pub event: Option<Event>,
    pub native: Option<Value>,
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
    Swapped,
}

/// The committed checkpoint; tool calls numbered up to `through` are durable in it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkspaceCheckpoint {
    pub slot: CheckpointSlot,
    pub kind: CheckpointKind,
    pub generation: u64,
    pub through: u64,
}

/// A tool's identity is (workspace_id, number); numbering starts at one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceToolCall {
    pub invocation_id: String,
    pub workspace_id: WorkspaceId,
    pub number: u64,
    pub call: WorkspaceOperation,
    pub analysis: WorkspaceOperationAnalysis,
}
