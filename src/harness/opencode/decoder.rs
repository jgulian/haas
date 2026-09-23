use std::collections::{HashMap, HashSet};

use anyhow::{Context, Result};
use serde::Deserialize;
use serde_json::Value;

use crate::harness::{event::*, manager::EventDecoder};

#[derive(Deserialize)]
#[serde(tag = "type")]
enum OpenCodeEvent {
    #[serde(rename = "message.updated")]
    MessageUpdated { properties: MessageUpdated },
    #[serde(rename = "message.part.updated")]
    MessagePartUpdated { properties: MessagePartUpdated },
    #[serde(rename = "message.part.delta")]
    MessagePartDelta { properties: MessagePartDelta },
    #[serde(rename = "session.status")]
    SessionStatus { properties: SessionStatus },
    #[serde(rename = "session.idle")]
    SessionIdle,
    #[serde(rename = "session.error")]
    SessionError { properties: SessionError },
    #[serde(rename = "session.compacted")]
    SessionCompacted,
    #[serde(rename = "session.deleted")]
    SessionDeleted,
    #[serde(other)]
    Other,
}

#[derive(Deserialize)]
struct MessageUpdated {
    info: MessageInfo,
}

#[derive(Deserialize)]
struct MessagePartUpdated {
    part: Part,
}

#[derive(Deserialize)]
struct SessionStatus {
    status: Option<Status>,
}

#[derive(Deserialize)]
struct SessionError {
    error: Option<ErrorInfo>,
}

#[derive(Deserialize)]
struct MessageInfo {
    id: String,
    role: MessageRole,
    time: Option<MessageTime>,
    finish: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum MessageRole {
    User,
    Assistant,
}

#[derive(Deserialize)]
struct MessageTime {
    completed: Option<f64>,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "kebab-case")]
enum Part {
    Text(ContentPart),
    Reasoning(ContentPart),
    StepStart {
        id: String,
        #[serde(rename = "messageID")]
        message_id: String,
    },
    StepFinish {
        id: Option<String>,
        #[serde(rename = "messageID")]
        message_id: String,
        reason: Option<String>,
        tokens: Option<Tokens>,
    },
    #[serde(other)]
    Other,
}

#[derive(Deserialize)]
struct ContentPart {
    id: String,
    #[serde(rename = "messageID")]
    message_id: String,
    text: String,
}

#[derive(Deserialize)]
struct Tokens {
    input: u64,
    output: u64,
    reasoning: Option<u64>,
    cache: Option<CacheTokens>,
}

#[derive(Deserialize)]
struct CacheTokens {
    read: Option<u64>,
    write: Option<u64>,
}

#[derive(Deserialize)]
struct MessagePartDelta {
    #[serde(rename = "partID")]
    part_id: String,
    #[serde(rename = "messageID")]
    message_id: String,
    field: String,
    delta: String,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
enum Status {
    Busy,
    Idle,
    #[serde(other)]
    Other,
}

#[derive(Deserialize)]
struct ErrorInfo {
    name: Option<String>,
    message: Option<String>,
    data: Option<ErrorData>,
}

#[derive(Deserialize)]
struct ErrorData {
    message: Option<String>,
}

#[derive(Default)]
struct Decoder {
    thread_id: String,
    messages: HashSet<String>,
    finished: HashSet<String>,
    parts: HashMap<String, ContentKind>,
    busy: bool,
    steps: HashMap<String, String>,
}

impl Decoder {
    fn convert(&mut self, event: &Value) -> Result<Vec<Event>> {
        let mut events = Vec::new();

        match OpenCodeEvent::deserialize(event).context("Invalid OpenCode event")? {
            OpenCodeEvent::MessageUpdated {
                properties: MessageUpdated { info },
            } => {
                let role = match info.role {
                    MessageRole::User => Role::User,
                    MessageRole::Assistant => Role::Assistant,
                };

                if self.messages.insert(info.id.clone()) {
                    events.push(Event::MessageStarted {
                        message_id: info.id.clone(),
                        role,
                    });
                }

                let completed = info.time.and_then(|time| time.completed).is_some();
                if completed && self.finished.insert(info.id.clone()) {
                    events.push(Event::MessageFinished {
                        message_id: info.id,
                        reason: info.finish,
                    });
                }
            }
            // Native tool data is persisted, but display conversion is deferred.
            OpenCodeEvent::MessagePartUpdated { properties } => match properties.part {
                Part::Text(content) => self.content(content, ContentKind::Text, &mut events),
                Part::Reasoning(content) => {
                    self.content(content, ContentKind::Reasoning, &mut events)
                }
                Part::StepStart { id, message_id } => {
                    self.steps.insert(message_id.clone(), id.clone());
                    events.push(Event::StepStarted {
                        message_id,
                        step_id: id,
                    });
                }
                Part::StepFinish {
                    id,
                    message_id,
                    reason,
                    tokens,
                } => {
                    let step_id = match self.steps.remove(&message_id) {
                        Some(step_id) => step_id,
                        None => id.context("Missing OpenCode step id")?,
                    };
                    events.push(Event::StepFinished {
                        message_id,
                        step_id,
                        reason,
                        usage: tokens.map(|tokens| TokenUsage {
                            input: tokens.input,
                            output: tokens.output,
                            reasoning: tokens.reasoning,
                            cache_read: tokens.cache.as_ref().and_then(|cache| cache.read),
                            cache_write: tokens.cache.as_ref().and_then(|cache| cache.write),
                        }),
                    });
                }
                Part::Other => {}
            },
            OpenCodeEvent::MessagePartDelta { properties: delta } => {
                if let Some(&kind) = self.parts.get(&delta.part_id)
                    && delta.field == "text"
                {
                    events.push(Event::ContentUpdated {
                        message_id: delta.message_id,
                        part_id: delta.part_id,
                        kind,
                        update: TextUpdate::Delta(delta.delta),
                    });
                }
            }
            OpenCodeEvent::SessionStatus {
                properties:
                    SessionStatus {
                        status: Some(Status::Busy),
                    },
            } if !self.busy => {
                self.busy = true;
                events.push(Event::TurnStarted);
            }
            OpenCodeEvent::SessionStatus {
                properties:
                    SessionStatus {
                        status: Some(Status::Idle),
                    },
            }
            | OpenCodeEvent::SessionIdle => self.idle(&mut events),
            OpenCodeEvent::SessionError {
                properties: SessionError { error },
            } => {
                self.busy = false;
                let aborted = error
                    .as_ref()
                    .is_some_and(|error| error.name.as_deref() == Some("MessageAbortedError"));
                let message = error
                    .and_then(|error| error.data.and_then(|data| data.message).or(error.message))
                    .unwrap_or_else(|| "OpenCode turn failed".to_owned());
                events.push(Event::TurnFinished {
                    outcome: if aborted {
                        TurnOutcome::Aborted {
                            reason: Some(message),
                        }
                    } else {
                        TurnOutcome::Failed { message }
                    },
                });
            }
            OpenCodeEvent::SessionCompacted => events.push(Event::Compacted),
            OpenCodeEvent::SessionDeleted => events.push(Event::ThreadStopped),
            OpenCodeEvent::SessionStatus { .. } | OpenCodeEvent::Other => {}
        }
        Ok(events)
    }

    fn content(&mut self, content: ContentPart, kind: ContentKind, events: &mut Vec<Event>) {
        self.parts.insert(content.id.clone(), kind);
        events.push(Event::ContentUpdated {
            message_id: content.message_id,
            part_id: content.id,
            kind,
            update: TextUpdate::Snapshot(content.text),
        });
    }

    fn idle(&mut self, events: &mut Vec<Event>) {
        if self.busy {
            self.busy = false;
            events.push(Event::TurnFinished {
                outcome: TurnOutcome::Completed,
            });
        }
    }
}

pub(super) fn session_id(event: &Value) -> Option<&str> {
    let p = &event["properties"];
    p["sessionID"]
        .as_str()
        .or_else(|| p["part"]["sessionID"].as_str())
        .or_else(|| p["info"]["sessionID"].as_str())
        .or_else(|| p["info"]["id"].as_str())
}

pub(super) fn decoder(thread_id: &str) -> Box<dyn EventDecoder> {
    Box::new(Decoder {
        thread_id: thread_id.to_owned(),
        ..Default::default()
    })
}

impl EventDecoder for Decoder {
    fn decode(&mut self, raw: &Value) -> Result<Vec<Event>> {
        if session_id(raw) != Some(self.thread_id.as_str()) {
            return Ok(vec![]);
        }

        self.convert(raw)
    }
}

#[cfg(test)]
#[path = "../../../tests/autogen/opencode_events.rs"]
mod tests;
