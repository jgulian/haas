//! What the OpenCode harness stores in a log row's `native`, and the session view it rebuilds
//! from it.

#[cfg(test)]
mod tests;

use std::collections::{HashMap, HashSet};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::harness::{ContentKind, Event, Role, TokenUsage, TurnOutcome};

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub(super) enum Native {
    /// A durable OpenCode event, exactly as `/sync/history` returned it.
    Event(Value),
    /// Precedes the request for the deferred call it names: the call as the model made it, and
    /// what formatting its result needs besides the result.
    Call {
        call_id: String,
        tool: String,
        arguments: Value,
        context: Value,
    },
    /// The user messages not sent yet, replacing any earlier list.
    Queue { messages: Vec<String> },
}

impl Native {
    pub(super) fn into_value(self) -> Value {
        serde_json::to_value(self).expect("native payloads serialize")
    }

    pub(super) fn from_value(value: &Value) -> Result<Self, ()> {
        Self::deserialize(value)
            .map_err(|error| tracing::error!("Invalid OpenCode native payload: {error}"))
    }
}

/// The parts of a session the harness needs, projected from its durable events.
#[derive(Default)]
pub(super) struct View {
    messages: HashSet<String>,
    finished: HashSet<String>,
    last_assistant: Option<Value>,
    tools: HashMap<String, Value>,
    /// Tool call IDs in the order they first appeared.
    calls: Vec<String>,
    /// Calls whose start, and whose output, has been projected.
    started: HashSet<String>,
    ended: HashSet<String>,
}

impl View {
    /// Update the view with one durable event and return its harness-neutral projection.
    pub(super) fn apply(&mut self, event: &Value) -> Vec<Event> {
        let part = &event["data"]["part"];
        if event_type(event) == "message.part.updated" && part["type"] == "tool" {
            return self.apply_tool(part);
        }
        self.project(event).into_iter().collect()
    }

    /// Record a tool part, and return the events its new state begins: the call once its input
    /// is complete, and its output once it has one.
    fn apply_tool(&mut self, part: &Value) -> Vec<Event> {
        let Some(call_id) = part["callID"].as_str() else {
            return Vec::new();
        };
        if !self.tools.contains_key(call_id) {
            self.calls.push(call_id.to_owned());
        }
        self.tools.insert(call_id.to_owned(), part.clone());

        let state = &part["state"];
        let status = state["status"].as_str().unwrap_or_default();
        let mut events = Vec::new();
        if status != "pending" && self.started.insert(call_id.to_owned()) {
            events.push(Event::ToolStarted {
                call_id: call_id.to_owned(),
                tool: part["tool"].as_str().unwrap_or_default().to_owned(),
                arguments: state["input"].clone(),
            });
        }
        let output = match status {
            "completed" => state["output"].as_str(),
            "error" => state["error"].as_str(),
            _ => None,
        };
        if let Some(output) = output
            && self.ended.insert(call_id.to_owned())
        {
            events.push(Event::ToolFinished {
                call_id: call_id.to_owned(),
                output: output.to_owned(),
                is_error: status == "error",
            });
        }
        events
    }

    /// The projection of an event that isn't a tool part.
    fn project(&mut self, event: &Value) -> Option<Event> {
        let data = &event["data"];
        match event_type(event) {
            "message.updated" => {
                let info = &data["info"];
                let id = info["id"].as_str()?.to_owned();
                let role = match info["role"].as_str()? {
                    "user" => Role::User,
                    "assistant" => Role::Assistant,
                    _ => return None,
                };
                if role == Role::Assistant {
                    self.last_assistant = Some(info.clone());
                }
                if self.messages.insert(id.clone()) {
                    return Some(Event::MessageStarted {
                        message_id: id,
                        role,
                    });
                }
                if role == Role::Assistant
                    && !info["time"]["completed"].is_null()
                    && self.finished.insert(id.clone())
                {
                    return Some(Event::MessageFinished {
                        message_id: id,
                        reason: info["finish"].as_str().map(str::to_owned),
                    });
                }
                None
            }
            "message.part.updated" => {
                let part = &data["part"];
                let message_id = part["messageID"].as_str()?.to_owned();
                match part["type"].as_str()? {
                    kind @ ("text" | "reasoning") => Some(Event::ContentUpdated {
                        message_id,
                        part_id: part["id"].as_str()?.to_owned(),
                        kind: if kind == "text" {
                            ContentKind::Text
                        } else {
                            ContentKind::Reasoning
                        },
                        text: part["text"].as_str()?.to_owned(),
                    }),
                    // One OpenCode step is one assistant message.
                    "step-start" => Some(Event::StepStarted {
                        step_id: message_id.clone(),
                        message_id,
                    }),
                    "step-finish" => {
                        let tokens = &part["tokens"];
                        let usage = tokens["input"].as_u64().zip(tokens["output"].as_u64()).map(
                            |(input, output)| TokenUsage {
                                input,
                                output,
                                reasoning: tokens["reasoning"].as_u64(),
                                cache_read: tokens["cache"]["read"].as_u64(),
                                cache_write: tokens["cache"]["write"].as_u64(),
                            },
                        );
                        Some(Event::StepFinished {
                            step_id: message_id.clone(),
                            message_id,
                            reason: part["reason"].as_str().map(str::to_owned),
                            usage,
                        })
                    }
                    _ => None,
                }
            }
            _ => None,
        }
    }

    /// The instruction files completed reads attached, which `read` leaves out from then on,
    /// as `Instruction.resolve` does.
    pub(super) fn loaded(&self) -> Vec<String> {
        self.tools
            .values()
            .filter(|part| {
                let state = &part["state"];
                part["tool"] == "read"
                    && state["status"] == "completed"
                    && state["time"]["compacted"].is_null()
            })
            .flat_map(|part| part["state"]["metadata"]["loaded"].as_array().cloned())
            .flatten()
            .filter_map(|path| path.as_str().map(str::to_owned))
            .collect()
    }

    pub(super) fn tool(&self, call_id: &str) -> Option<&Value> {
        self.tools.get(call_id)
    }

    /// Calls left running for HaaS to answer, in the order the model made them.
    pub(super) fn deferred(&self) -> Vec<String> {
        self.calls
            .iter()
            .filter(|call_id| {
                let state = &self.tools[call_id.as_str()]["state"];
                state["status"] == "running" && !state["metadata"]["haas_deferred"].is_null()
            })
            .cloned()
            .collect()
    }

    /// How the turn ended, judged by its last assistant message.
    pub(super) fn outcome(&self) -> TurnOutcome {
        let Some(error) = self.last_assistant.as_ref().map(|info| &info["error"]) else {
            return TurnOutcome::Completed;
        };
        if error.is_null() {
            return TurnOutcome::Completed;
        }
        let name = error["name"].as_str().unwrap_or("UnknownError");
        if name == "MessageAbortedError" {
            return TurnOutcome::Interrupted { reason: None };
        }
        TurnOutcome::Failed {
            message: error["data"]["message"].as_str().unwrap_or(name).to_owned(),
        }
    }

    /// Where the step waiting for a model call begins in `events`: the creation of the newest
    /// assistant message that is still incomplete. Without one, every event belongs to the log.
    pub(super) fn step_start(&self, events: &[Value]) -> usize {
        let mut first = HashMap::new();
        let mut open = None;
        for (index, event) in events.iter().enumerate() {
            if event_type(event) != "message.updated" {
                continue;
            }
            let info = &event["data"]["info"];
            let Some(id) = info["id"].as_str() else {
                continue;
            };
            if info["role"] != "assistant" || self.messages.contains(id) {
                continue;
            }
            let first = *first.entry(id).or_insert(index);
            if info["time"]["completed"].is_null() {
                open = Some(first);
            } else if open == Some(first) {
                open = None;
            }
        }
        open.unwrap_or(events.len())
    }
}

/// The event type without its durable version, such as `message.updated` for
/// `message.updated.1`.
fn event_type(event: &Value) -> &str {
    let kind = event["type"].as_str().unwrap_or_default();
    kind.rsplit_once('.')
        .filter(|(_, version)| version.chars().all(|c| c.is_ascii_digit()))
        .map_or(kind, |(kind, _)| kind)
}
