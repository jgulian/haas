use std::{fmt, str::FromStr};

use super::event::Event;
use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use tokio::sync::mpsc;

use crate::database::EventCursor;

/// Harness-owned identity, independent of the outer session ID.
pub type ThreadId = String;

#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct EventBatch {
    /// Acknowledge this cursor only after processing the entire batch.
    pub cursor: EventCursor,
    /// The normalized event stored at this cursor, as a one-element list.
    pub events: Vec<Event>,
}

/// Consume events asynchronously with `recv().await`.
pub type EventStream = mpsc::Receiver<Result<EventBatch>>;

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(into = "String", try_from = "String")]
pub struct Model {
    pub provider: String,
    pub id: String,
}

impl fmt::Display for Model {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.provider, self.id)
    }
}

impl FromStr for Model {
    type Err = anyhow::Error;

    fn from_str(value: &str) -> Result<Self> {
        let (provider, id) = value.split_once('/').context("Expected provider/model")?;
        ensure!(
            !provider.is_empty() && !id.is_empty(),
            "Expected provider/model"
        );

        Ok(Self {
            provider: provider.to_owned(),
            id: id.to_owned(),
        })
    }
}

impl TryFrom<String> for Model {
    type Error = anyhow::Error;

    fn try_from(value: String) -> Result<Self> {
        value.parse()
    }
}

impl From<Model> for String {
    fn from(model: Model) -> Self {
        model.to_string()
    }
}

#[derive(Default, serde::Serialize, serde::Deserialize)]
pub struct ThreadOptions {
    pub system_prompt: Option<String>,
    pub model: Option<Model>,
}

/// Implementations own their server from construction until drop.
#[async_trait]
pub trait HarnessManager: Send + Sync {
    async fn start_thread(&self, options: ThreadOptions) -> Result<ThreadId>;

    /// Attach the outer identity before allowing messages or callbacks.
    async fn bind_session(&self, thread_id: &str, session_id: &str) -> Result<()>;

    async fn stop_thread(&self, thread_id: &str) -> Result<()>;

    async fn send(&self, thread_id: &str, message: &str) -> Result<()>;
}
