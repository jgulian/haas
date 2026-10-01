//! Harnesses behind one contract. `contract` holds the log's `event_data` types and the `Harness`
//! trait the harness manager drives; `opencode` and `codex` implement it and share the model
//! `gateway`. `event` holds the harness-neutral events a thread records. Start at `contract`.
use anyhow::{Result, bail};

mod codex;
pub mod contract;
mod event;
mod gateway;
mod opencode;
#[cfg(test)]
mod test_support;

pub use event::{ContentKind, Event, Role, TokenUsage, TurnOutcome};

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
