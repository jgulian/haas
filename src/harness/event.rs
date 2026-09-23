use serde::{Deserialize, Serialize};

/// Harness-neutral events. Database thread identity and cursor live in the envelope.
/// These describe user-facing activity, not lossless logs or replacement model context.
/// A turn may contain multiple model steps, messages, and tool calls.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Event {
    TurnStarted,
    TurnFinished {
        outcome: TurnOutcome,
    },
    MessageStarted {
        message_id: String,
        role: Role,
    },
    ContentUpdated {
        message_id: String,
        part_id: String,
        kind: ContentKind,
        update: TextUpdate,
    },
    MessageFinished {
        message_id: String,
        reason: Option<String>,
    },
    StepStarted {
        message_id: String,
        step_id: String,
    },
    StepFinished {
        message_id: String,
        step_id: String,
        reason: Option<String>,
        usage: Option<TokenUsage>,
    },
    Compacted,
    ThreadStopped,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    User,
    Assistant,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContentKind {
    Text,
    Reasoning,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", content = "text", rename_all = "snake_case")]
pub enum TextUpdate {
    /// Replace this part's content. OpenCode emits snapshots as well as deltas.
    Snapshot(String),
    Delta(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum TurnOutcome {
    Completed,
    Aborted { reason: Option<String> },
    Failed { message: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TokenUsage {
    /// Non-cached input tokens. Cache reads/writes are counted separately.
    pub input: u64,
    /// Output tokens excluding reasoning tokens.
    pub output: u64,
    pub reasoning: Option<u64>,
    pub cache_read: Option<u64>,
    pub cache_write: Option<u64>,
}
