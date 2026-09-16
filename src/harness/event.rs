use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Harness-neutral events. Database thread identity and cursor live in the envelope.
/// These describe user-facing activity, not lossless logs or replacement model context.
/// A turn may contain multiple model steps, messages, and tool calls.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Event {
    TurnStarted {
        turn_id: Option<String>,
    },
    TurnFinished {
        turn_id: Option<String>,
        outcome: TurnOutcome,
    },
    MessageStarted {
        message_id: String,
        role: Role,
        phase: Option<MessagePhase>,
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
    /// Defined for future tool integration; not emitted by the current adapter.
    ToolRequested {
        call_id: String,
        message_id: Option<String>,
        tool: String,
        input: ToolInput,
    },
    /// Match by call_id, never by adjacency: parallel calls can finish in any order.
    ToolFinished {
        call_id: String,
        outcome: ToolOutcome,
    },
    UsageUpdated {
        scope: UsageScope,
        usage: TokenUsage,
    },
    Compacted,
    ThreadStopped,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    System,
    Developer,
    User,
    Assistant,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MessagePhase {
    Commentary,
    Final,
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

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", content = "value", rename_all = "snake_case")]
pub enum ToolInput {
    Json(Value),
    Text(String),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ToolOutcome {
    // Tool-specific output schemas remain opaque, including structured/image output.
    Success { output: Value },
    Failure { message: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum UsageScope {
    Message { message_id: String },
    Turn { turn_id: String },
    Thread,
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
