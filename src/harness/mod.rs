//! Harnesses behind one contract. `contract` holds the log's `event_data` types and the `Harness`
//! trait the harness manager drives; `opencode` and `codex` implement it and share the model
//! `gateway`. `event` holds the harness-neutral events a thread records. `manager` is the
//! harness manager unit, which claims threads and drives their sessions through the contract.
//! `image` prepares workspace images for both harnesses' models. Start at `contract`.
use anyhow::{Result, bail};
use chrono::{DateTime, Utc};
use serde_json::Value;

use self::contract::{LogEntry, Request};
use crate::tools::{WorkspaceMetadata, WorkspaceRequest, WorkspaceTool};

pub(crate) mod codex;
pub mod contract;
mod event;
mod gateway;
mod image;
pub mod manager;
pub(crate) mod opencode;
#[cfg(test)]
pub(crate) mod test_support;
#[cfg(test)]
mod tests;

pub use event::{ContentKind, Event, TurnOutcome};

/// What a session tells the model about where, when and as what it runs: the thread-level
/// fields, fixed when the session opens, and the workspace's answers to the requests a turn waits
/// for before it starts (see [`Metadata::turn_requests`]).
#[derive(Clone, Debug, Default)]
struct Metadata {
    model: String,
    agent: Option<String>,
    reasoning_effort: Option<String>,
    workspace: Option<WorkspaceMetadata>,
    /// The workspace's clock as the current turn starts, set until the turn ends. Every date the
    /// model sees comes from it, never this host's clock.
    turn_time: Option<DateTime<Utc>>,
}

impl Metadata {
    /// The workspace has answered everything the next turn needs to start.
    fn ready(&self) -> bool {
        self.workspace.is_some() && self.turn_time.is_some()
    }

    /// The workspace requests the next turn still needs, leaving out any already `pending`: the
    /// metadata before the first turn, and the clock before every turn. They go out in one batch,
    /// so one round trip answers both.
    fn turn_requests<'a>(&self, pending: impl IntoIterator<Item = &'a Request>) -> Vec<LogEntry> {
        let pending: Vec<&Request> = pending.into_iter().collect();
        let metadata = self.workspace.is_none().then_some(WorkspaceTool::Metadata);
        let clock = self.turn_time.is_none().then_some(WorkspaceTool::Clock);
        metadata
            .into_iter()
            .chain(clock)
            .map(|tool| {
                Request::Workspace(WorkspaceRequest {
                    tool,
                    checkpoint: false,
                })
            })
            .filter(|request| !pending.contains(&request))
            .map(|request| LogEntry::Request {
                request,
                native: Value::Null,
            })
            .collect()
    }
}

#[derive(
    Debug,
    Clone,
    Copy,
    Default,
    PartialEq,
    Eq,
    Hash,
    serde::Serialize,
    serde::Deserialize,
    utoipa::ToSchema,
)]
#[serde(rename_all = "lowercase")]
pub enum HarnessType {
    #[default]
    OpenCode,
    Codex,
}

impl HarnessType {
    pub(crate) fn as_sql(self) -> &'static str {
        match self {
            Self::OpenCode => "opencode",
            Self::Codex => "codex",
        }
    }

    pub(crate) fn from_sql(value: &str) -> Result<Self> {
        match value {
            "opencode" => Ok(Self::OpenCode),
            "codex" => Ok(Self::Codex),
            other => bail!("Invalid harness type: {other}"),
        }
    }
}
