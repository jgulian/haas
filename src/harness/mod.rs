use anyhow::{Result, bail};

mod event;
mod manager;
mod opencode;

pub use event::{
    ContentKind, Event, Role, TokenUsage, ToolInvocationOutcome, ToolInvocationPreparation,
    TurnOutcome, WorkspaceCall,
};
pub use manager::{EventBatch, EventStream, HarnessManager, Model, ThreadId, ThreadOptions};
pub use opencode::{OpenCode, OpenCodeConfig, router as opencode_router};

#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize,
)]
#[serde(rename_all = "lowercase")]
pub enum HarnessType {
    #[default]
    OpenCode,
}

impl HarnessType {
    pub(crate) fn as_sql(self) -> &'static str {
        match self {
            Self::OpenCode => "opencode",
        }
    }

    pub(crate) fn from_sql(value: &str) -> Result<Self> {
        match value {
            "opencode" => Ok(Self::OpenCode),
            other => bail!("Invalid harness type: {other}"),
        }
    }
}
