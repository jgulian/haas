use anyhow::{Result, bail};

pub mod contract;
mod event;

pub use event::{
    ContentKind, Event, Role, TokenUsage, ToolInvocationOutcome, ToolInvocationPreparation,
    TurnOutcome, WorkspaceCall,
};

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
