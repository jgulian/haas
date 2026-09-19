use anyhow::Result;
use async_trait::async_trait;
use serde_json::Value;

use super::records::*;

#[async_trait]
pub trait SessionStore: Send + Sync {
    /// Atomically insert a session and first thread for an existing workspace.
    /// Reject a workspace already attached to a session.
    async fn create_session(&self, session: NewSession) -> Result<SessionRecord>;

    async fn get_session(&self, id: &str) -> Result<Option<SessionRecord>>;
}

#[async_trait]
pub trait ThreadStore: Send + Sync {
    /// Allocate a new database ID and insert an active thread into an existing session.
    async fn add_thread(&self, session_id: &str, thread: NewThread) -> Result<ThreadRecord>;

    async fn get_thread(&self, id: &str) -> Result<Option<ThreadRecord>>;

    /// Include inactive and failed threads; threads are never deleted.
    async fn list_threads(&self, session_id: &str) -> Result<Vec<ThreadRecord>>;

    async fn set_thread_status(&self, id: &str, status: ThreadStatus) -> Result<()>;
}

#[async_trait]
pub trait EventStore: Send + Sync {
    /// Atomically append a batch in input order, returning only after commit.
    /// Allocate monotonically increasing cursors per thread, starting at one.
    /// Concurrent appends must not reuse cursors or interleave a batch.
    async fn append_events(&self, thread_id: &str, events: Vec<Value>) -> Result<Vec<EventRecord>>;

    /// Return up to `limit` events in cursor order, strictly after `after`.
    /// Zero starts at the beginning. Reading does not acknowledge or delete events.
    async fn read_events(
        &self,
        thread_id: &str,
        after: EventCursor,
        limit: usize,
    ) -> Result<Vec<EventRecord>>;
}

#[async_trait]
pub trait WorkspaceStore: Send + Sync {
    async fn create_workspace(&self, workspace: WorkspaceRecord) -> Result<()>;

    /// Record a real tool call, initially uncommitted, for a live or swapped workspace.
    /// Allocate a durable per-workspace number atomically; never reuse numbers.
    async fn append_tool_call(
        &self,
        id: &str,
        call: crate::tools::ToolCall,
    ) -> Result<WorkspaceToolCall>;

    /// Return records in number order, strictly after `after`.
    async fn read_tool_calls(
        &self,
        id: &str,
        after: u64,
        limit: usize,
    ) -> Result<Vec<WorkspaceToolCall>>;

    async fn get_workspace(&self, id: &str) -> Result<Option<WorkspaceRecord>>;

    /// Update state and snapshot path together.
    async fn set_workspace_state(&self, id: &str, state: WorkspaceState) -> Result<()>;

    /// Append to a swapped workspace's buffer; reject a live workspace.
    /// Allocate monotonically increasing per-workspace cursors starting at one.
    async fn buffer_tool_call(&self, id: &str, call: ToolCall) -> Result<BufferedToolCall>;

    /// Read in cursor order, strictly after `after`, without removing entries.
    async fn read_buffered_tool_calls(
        &self,
        id: &str,
        after: WriteCursor,
        limit: usize,
    ) -> Result<Vec<BufferedToolCall>>;
}

/// Implement the four small traits to supply a backend. No extra implementation needed.
pub trait DatabaseStore: SessionStore + ThreadStore + EventStore + WorkspaceStore {}

impl<T: SessionStore + ThreadStore + EventStore + WorkspaceStore> DatabaseStore for T {}
