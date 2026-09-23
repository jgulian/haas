mod event;
mod manager;
mod opencode;

pub use event::{ContentKind, Event, Role, TextUpdate, TokenUsage, TurnOutcome};
pub use manager::{
    EventBatch, EventDecoder, EventStream, HarnessManager, Model, ThreadId, ThreadOptions,
};
pub use opencode::{OpenCode, OpenCodeConfig, router as opencode_router};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum HarnessType {
    OpenCode,
}
