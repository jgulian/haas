//! The harness-neutral events of a thread's log. Start at [`Event`].

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Harness-neutral events of a thread's log, authored by HaaS or decoded from the harness.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Event {
    /// The harness started a turn for a user message that arrived while it was idle. Messages
    /// sent during a turn join it.
    TurnStarted,
    /// The turn ended, and the harness is idle until the next user message.
    TurnFinished { outcome: TurnOutcome },
    /// Text or reasoning the model wrote: one part of its message, whole, once the part is
    /// complete. Each part has one.
    Content {
        /// The model's message the part belongs to.
        message_id: String,
        /// Unique to the part within its message.
        part_id: String,
        kind: ContentKind,
        text: String,
    },
    /// The model called a tool, named and with arguments as the harness shows them natively.
    ToolStarted {
        /// The ID its [`Event::ToolFinished`] carries too.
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
}

/// Whether [`Event::Content`] is the model's answer or its reasoning.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContentKind {
    Text,
    Reasoning,
}

/// How a turn ended.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum TurnOutcome {
    /// The model finished its answer.
    Completed,
    /// An interrupt stopped the turn.
    Interrupted { reason: Option<String> },
    /// The harness gave up on the turn; `message` is its explanation.
    Failed { message: String },
}
