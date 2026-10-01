//! Harnesses behind one contract. `contract` holds the log's `event_data` types and the `Harness`
//! trait the harness manager drives; `opencode` and `codex` implement it and share the model
//! `gateway`. `event` holds the harness-neutral events a thread records. `manager` is the
//! harness manager unit, which claims threads and drives their sessions through the contract.
//! Start at `contract`.
use anyhow::{Result, bail};

use crate::tools::WorkspaceMetadata;

pub(crate) mod codex;
pub mod contract;
mod event;
mod gateway;
pub mod manager;
pub(crate) mod opencode;
#[cfg(test)]
pub(crate) mod test_support;

pub use event::{ContentKind, Event, Role, TokenUsage, TurnOutcome};

/// What a session tells the model about where and as what it runs: the thread-level fields,
/// fixed when the session opens, and the workspace's answer to its metadata request once it
/// arrives.
#[derive(Clone, Debug, Default)]
struct Metadata {
    model: String,
    agent: Option<String>,
    reasoning_effort: Option<String>,
    workspace: Option<WorkspaceMetadata>,
}

#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize,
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
