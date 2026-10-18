//! The harness-neutral events of a thread's log. `tests/fixtures/event_schema.json` pins their
//! JSON Schema, from which the Python SDK's event types are generated. Start at [`Event`].

#[cfg(test)]
mod tests;

use schemars::{JsonSchema, Schema};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Harness-neutral events of a thread's log, authored by HaaS or decoded from the harness.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
#[schemars(transform = title_variants)]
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
    /// The harness made one model call itself, which HaaS never saw: only what the harness
    /// recorded of it.
    ModelCalled {
        /// The model endpoint's ID for its response.
        response_id: String,
        model: String,
        /// The call's token usage, as the harness reported it.
        usage: Value,
    },
}

/// Whether [`Event::Content`] is the model's answer or its reasoning.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ContentKind {
    Text,
    Reasoning,
}

/// How a turn ended.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
#[schemars(transform = title_variants)]
pub enum TurnOutcome {
    /// The model finished its answer.
    Completed,
    /// An interrupt stopped the turn.
    Interrupted { reason: Option<String> },
    /// The harness gave up on the turn; `message` is its explanation.
    Failed { message: String },
}

/// Titles each variant of an internally tagged enum's schema with its tag in PascalCase, which is
/// its Rust name, so code generated from the schema names the variant the same way.
fn title_variants(schema: &mut Schema) {
    let variants = schema
        .get_mut("oneOf")
        .and_then(Value::as_array_mut)
        .expect("a tagged enum with fields has a oneOf schema");
    for variant in variants {
        let tag = variant["properties"]["type"]["const"]
            .as_str()
            .expect("every variant's schema has a constant tag");
        let title: String = tag
            .split('_')
            .map(|word| word[..1].to_uppercase() + &word[1..])
            .collect();
        variant["title"] = Value::String(title);
    }
}
