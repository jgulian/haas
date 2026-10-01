use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Harness-neutral events of a thread's log, authored by HaaS or decoded from the harness.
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
    /// A durable snapshot of a part's full text; later snapshots replace earlier ones.
    ContentUpdated {
        message_id: String,
        part_id: String,
        kind: ContentKind,
        text: String,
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
    /// The model called a tool, named and with arguments as the harness shows them natively.
    ToolStarted {
        call_id: String,
        tool: String,
        arguments: Value,
    },
    /// A tool call's output, exactly as the model sees it. `is_error` marks a call that failed or
    /// was aborted.
    ToolFinished {
        call_id: String,
        output: String,
        is_error: bool,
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
#[serde(tag = "type", rename_all = "snake_case")]
pub enum TurnOutcome {
    Completed,
    Interrupted { reason: Option<String> },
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
