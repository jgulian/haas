//! Client tool calls: harness tool calls that the client, not the workspace, answers.
//!
//! [`SessionManager`](super::SessionManager) owns the pending calls; a harness adapter
//! holds a [`PendingClientTool`] while the call waits, with no deadline, for the answer.
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;

/// A client's answer to one tool call: `{"output": ...}` or `{"error": ...}`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ClientToolResult {
    Output(String),
    Error(String),
}

/// Pending calls by (database thread ID, harness call ID). They live only in memory.
pub(super) type Waiters = Arc<Mutex<HashMap<(String, String), oneshot::Sender<ClientToolResult>>>>;

/// A registered client tool call. Dropping it stops accepting an answer for the call.
pub struct PendingClientTool {
    pub(super) key: (String, String),
    pub(super) waiters: Waiters,
    pub(super) receiver: oneshot::Receiver<ClientToolResult>,
}

impl PendingClientTool {
    /// Waits until the client answers or the call is released.
    ///
    /// # Errors
    ///
    /// Fails when the call is released without an answer, as when its session stops.
    pub async fn result(mut self) -> Result<ClientToolResult> {
        (&mut self.receiver)
            .await
            .context("Client tool call was released without a result")
    }
}

impl Drop for PendingClientTool {
    fn drop(&mut self) {
        self.waiters.lock().unwrap().remove(&self.key);
    }
}
