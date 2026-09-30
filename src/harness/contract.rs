//! The JSON stored as `event_data` in thread log rows, shared by every unit that reads or writes
//! them and by the Python SDK (`tests/fixtures/event_data.json` pins the encodings). Only the
//! variants the API reads or writes are here; the harness manager adds the rest of the contract.

#[cfg(test)]
mod tests;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::Event;

/// Work the harness needs from someone else: a `request` row.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum Request {
    /// One OpenAI Responses API call (`POST /responses`), as the harness built it.
    Model { body: Value },
    Tool {
        name: String,
        arguments: Value,
        executor: Executor,
    },
}

/// A `response` row: written by others and addressed to the harness.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum Response {
    /// `idempotency_key` identifies one send, so a client retrying it can find the message it
    /// already wrote; the harness ignores it.
    UserMessage {
        text: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        idempotency_key: Option<String>,
    },
    Interrupt {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        idempotency_key: Option<String>,
    },
    /// Every server-sent event's `data` of the Responses API stream, in order. A call that
    /// failed before the model answered is a single `error` event.
    ModelResult {
        events: Vec<Value>,
    },
    ToolResult(ToolResult),
}

/// A tool call's result. A command that ran and exited non-zero is an `Output`, with the exit
/// status in it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ToolResult {
    Output(String),
    Error(String),
}

/// A `log` row: harness output that answers nothing. An empty batch's row is `null` instead.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Log {
    #[serde(default)]
    pub event: Option<Event>,
    /// Owned by the harness implementation; nobody else reads it.
    #[serde(default)]
    pub native: Option<Value>,
}

/// Who runs a tool call.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Executor {
    Workspace,
    Client,
    Mcp,
}

/// A tool offered to a thread's model, stored in the thread's `available_tools`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolDefinition {
    pub name: String,
    pub description: String,
    /// JSON Schema the model is shown for the tool's arguments.
    pub parameters: Value,
    pub executor: Executor,
}
