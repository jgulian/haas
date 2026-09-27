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
