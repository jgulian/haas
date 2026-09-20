mod event;
mod manager;
pub mod opencode;

pub use event::{
    ContentKind, Event, MessagePhase, Role, TextUpdate, TokenUsage, ToolInput, ToolOutcome,
    TurnOutcome, UsageScope,
};
pub use manager::{
    EventBatch, EventDecoder, EventStream, HarnessManager, RawEventStream, ThreadId, ThreadOptions,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum HarnessType {
    OpenCode,
}
