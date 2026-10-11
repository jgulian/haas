//! What the Codex harness stores in a log row's `native`: markers that let the log rebuild a
//! session, code-mode cell records, and Codex's completed items with the content events they
//! project to.

#[cfg(test)]
mod tests;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::code_mode::Record;
use crate::harness::{ContentKind, contract::LogEntry, event::Event};

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub(super) enum Native {
    /// Precedes a model request: how many input items are Codex's initial context, and how many
    /// items of a compacted history come before them (Codex puts its initial context after the
    /// history it compacted; otherwise it leads).
    Model {
        initial_context: usize,
        #[serde(default)]
        compacted: usize,
    },
    /// Precedes the model request of a compaction (`thread/compact/start`): how many leading
    /// input items are Codex's initial context. The request's input is that context, the history
    /// and Codex's compaction prompt.
    Compact { initial_context: usize },
    /// Precedes the request for the call it names, requested at `at` (Unix milliseconds): the
    /// call as the model made it, and what formatting its answer needs besides the answer.
    Call {
        call_id: String,
        tool: String,
        arguments: Value,
        context: Value,
        at: u64,
    },
    /// A call the harness answered without a request.
    Answered { call_id: String, output: String },
    /// Logged with an interrupted turn's end: the items Codex adds to the history.
    Aborted { items: Vec<Value> },
    /// The user messages waiting to be sent.
    Queue { messages: Vec<String> },
    /// A completed Codex thread item, kept for inspection only.
    Item(Value),
    /// Code mode: a cell's input, or what the harness did with what a cell did.
    Cell(Record),
}

/// What the harness stores in a request row's `native`: whose answer the response is. Other
/// requests, such as model calls, have `null`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub(super) enum Awaiting {
    /// A call of the last model result, by its call ID.
    Call(String),
    /// A call an `exec` script made: its cell, and the script's ID for the call.
    Nested { cell: u64, tool: String },
}

impl Awaiting {
    /// Who waits on a request, from the `native` the harness wrote beside it.
    pub(super) fn read(native: &Value) -> Option<Self> {
        Self::deserialize(native).ok()
    }

    pub(super) fn native(&self) -> Value {
        serde_json::to_value(self).expect("request natives serialize")
    }
}

impl Native {
    pub(super) fn into_log(self, event: Option<Event>) -> LogEntry {
        LogEntry::Log {
            event,
            native: Some(serde_json::to_value(self).expect("native payloads serialize")),
        }
    }

    /// The content snapshot of a completed item, from Codex or straight from a model result:
    /// assistant text, or a reasoning summary.
    pub(super) fn item_event(&self) -> Option<Event> {
        let Self::Item(item) = self else {
            return None;
        };
        let id = item["id"].as_str()?.to_owned();
        let (kind, text) = match item["type"].as_str()? {
            "agentMessage" => (ContentKind::Text, item["text"].as_str()?.to_owned()),
            "message" if item["role"] == "assistant" => {
                let text: Vec<&str> = item["content"]
                    .as_array()?
                    .iter()
                    .filter_map(|part| part["text"].as_str())
                    .collect();
                (ContentKind::Text, text.concat())
            }
            "reasoning" => {
                // Codex's items hold the summary as strings; model results as parts.
                let summary: Vec<&str> = item["summary"]
                    .as_array()?
                    .iter()
                    .filter_map(|part| part.as_str().or_else(|| part["text"].as_str()))
                    .collect();
                if summary.is_empty() {
                    return None;
                }
                (ContentKind::Reasoning, summary.join("\n\n"))
            }
            _ => return None,
        };
        Some(Event::Content {
            message_id: id.clone(),
            part_id: id,
            kind,
            text,
        })
    }
}
