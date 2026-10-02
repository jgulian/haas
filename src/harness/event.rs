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
    TurnStarted,
    TurnFinished {
        outcome: TurnOutcome,
    },
    /// Text or reasoning the model wrote: one part of its message, whole, once the part is
    /// complete. Each part has one.
    Content {
        message_id: String,
        part_id: String,
        kind: ContentKind,
        text: String,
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
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ContentKind {
    Text,
    Reasoning,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "snake_case")]
#[schemars(transform = title_variants)]
pub enum TurnOutcome {
    Completed,
    Interrupted { reason: Option<String> },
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
