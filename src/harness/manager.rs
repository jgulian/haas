use super::event::Event;
use anyhow::Result;
use async_trait::async_trait;
use tokio::sync::mpsc;

/// Harness-owned identity, independent of the outer session ID.
pub type ThreadId = String;
pub use crate::database::EventCursor;

#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct EventBatch {
    /// Acknowledge this cursor only after processing the entire batch.
    pub cursor: EventCursor,
    /// All display events produced by one committed native event. May be empty.
    pub events: Vec<Event>,
}

/// Consume events asynchronously with `recv().await`.
pub type EventStream = mpsc::Receiver<Result<EventBatch>>;

#[derive(Default, serde::Serialize, serde::Deserialize)]
pub struct ThreadOptions {
    pub system_prompt: Option<String>,
    pub model: Option<String>,
}

/// Implementations own their server from construction until drop.
#[async_trait]
pub trait HarnessManager: Send + Sync {
    async fn start_thread(&self, options: ThreadOptions) -> Result<ThreadId>;

    /// Attach the outer identity before allowing messages or callbacks.
    async fn bind_session(&self, _thread_id: &str, _session_id: &str) -> Result<()> {
        Ok(())
    }

    async fn stop_thread(&self, thread_id: &str) -> Result<()>;

    async fn send(&self, thread_id: &str, message: &str) -> Result<()>;

    /// Subscribe before sending messages. Cursors are assigned after persistence.
    async fn events(&self, thread_id: &str) -> Result<RawEventStream>;

    /// A fresh stateful converter for replaying a thread from its first raw event.
    fn decoder(&self, thread_id: &str) -> Box<dyn EventDecoder>;
}

/// Thread-scoped native JSON events, before conversion or database cursor assignment.
/// The thread record identifies the harness format. JSON fields are retained unchanged.
pub type RawEventStream = mpsc::Receiver<Result<serde_json::Value>>;

/// Conversion happens after persistence. A native event can yield zero or more display events.
pub trait EventDecoder: Send {
    fn decode(&mut self, raw: &serde_json::Value) -> Result<Vec<Event>>;
}
