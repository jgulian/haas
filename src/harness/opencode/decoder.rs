use std::collections::{HashMap, HashSet};

use anyhow::{Context, Result};
use serde::Deserialize;
use serde_json::Value;

use crate::{
    database::{EventCursor, EventRecord, NewEvent},
    harness::event::*,
};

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

/// Decoding state folded from a thread's committed log rows, so it survives restarts.
#[derive(Default)]
pub(super) struct Decoder {
    cursor: EventCursor,
    active: bool,
    busy: bool,
    messages: HashSet<String>,
    finished: HashSet<String>,
    parts: HashMap<String, ContentKind>,
    steps: HashMap<String, String>,
}

impl Decoder {
    /// Folds every row after the last one applied.
    pub(super) fn catch_up(&mut self, records: &[EventRecord]) {
        for record in records {
            if record.cursor > self.cursor {
                self.apply(record);
            }
        }
    }

    pub(super) fn cursor(&self) -> EventCursor {
        self.cursor
    }

    fn apply(&mut self, record: &EventRecord) {
        self.cursor = record.cursor;
        match &record.event {
            Some(Event::TurnStarted) => self.active = true,
            Some(Event::TurnFinished { .. }) => self.active = false,
            Some(Event::MessageStarted { message_id, .. }) => {
                self.messages.insert(message_id.clone());
            }
            Some(Event::MessageFinished { message_id, .. }) => {
                self.finished.insert(message_id.clone());
            }
            Some(Event::ContentUpdated { part_id, kind, .. }) => {
                self.parts.insert(part_id.clone(), *kind);
            }
            Some(Event::StepStarted {
                message_id,
                step_id,
            }) => {
                self.steps.insert(message_id.clone(), step_id.clone());
            }
            Some(Event::StepFinished { message_id, .. }) => {
                self.steps.remove(message_id);
            }
            _ => {}
        }

        let native = record
            .native
            .as_ref()
            .and_then(|native| OpenCodeEvent::deserialize(native).ok());
        match native {
            Some(OpenCodeEvent::SessionStatus {
                properties:
                    SessionStatus {
                        status: Some(Status::Busy),
                    },
            }) => self.busy = true,
            Some(
                OpenCodeEvent::SessionStatus {
                    properties:
                        SessionStatus {
                            status: Some(Status::Idle),
                        },
                }
                | OpenCodeEvent::SessionIdle
                | OpenCodeEvent::SessionError { .. },
            ) => self.busy = false,
            _ => {}
        }
    }

    /// Log rows for one native event; the payload rides on the first row, or alone when unmapped.
    pub(super) fn log_rows(&self, native: Value) -> Vec<NewEvent> {
        let events = self.decode(&native).unwrap_or_else(|error| {
            tracing::warn!("Store undecodable OpenCode event: {error:#}");
            Vec::new()
        });
        let mut native = Some(native);
        let mut rows: Vec<NewEvent> = events
            .into_iter()
            .map(|event| NewEvent {
                event: Some(event),
                native: native.take(),
            })
            .collect();
        if let Some(native) = native {
            rows.push(NewEvent {
                event: None,
                native: Some(native),
            });
        }
        rows
    }

    /// A new user message starts a turn on an inactive thread; on an active one it steers.
    pub(super) fn decode(&self, event: &Value) -> Result<Vec<Event>> {
        let mut events = Vec::new();

        match OpenCodeEvent::deserialize(event).context("Invalid OpenCode event")? {
            OpenCodeEvent::MessageUpdated {
                properties: MessageUpdated { info },
            } => {
                let role = match info.role {
                    MessageRole::User => Role::User,
                    MessageRole::Assistant => Role::Assistant,
                };

                if !self.messages.contains(&info.id) {
                    if role == Role::User && !self.active {
                        events.push(Event::TurnStarted);
                    }
                    events.push(Event::MessageStarted {
                        message_id: info.id.clone(),
                        role,
                    });
                }

                let completed = info.time.and_then(|time| time.completed).is_some();
                if completed && !self.finished.contains(&info.id) {
                    events.push(Event::MessageFinished {
                        message_id: info.id,
                        reason: info.finish,
                    });
                }
            }
            OpenCodeEvent::MessagePartUpdated { properties } => match properties.part {
                Part::Text(content) => events.push(content.snapshot(ContentKind::Text)),
                Part::Reasoning(content) => events.push(content.snapshot(ContentKind::Reasoning)),
                Part::StepStart { id, message_id } => events.push(Event::StepStarted {
                    message_id,
                    step_id: id,
                }),
                Part::StepFinish {
                    id,
                    message_id,
                    reason,
                    tokens,
                } => {
                    let step_id = match self.steps.get(&message_id) {
                        Some(step_id) => step_id.clone(),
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
                        status: Some(Status::Idle),
                    },
            }
            | OpenCodeEvent::SessionIdle
                if self.active && self.busy =>
            {
                events.push(Event::TurnFinished {
                    outcome: TurnOutcome::Completed,
                })
            }
            OpenCodeEvent::SessionError {
                properties: SessionError { error },
            } if self.active => {
                let interrupted = error
                    .as_ref()
                    .is_some_and(|error| error.name.as_deref() == Some("MessageAbortedError"));
                let message = error
                    .and_then(|error| error.data.and_then(|data| data.message).or(error.message))
                    .unwrap_or_else(|| "OpenCode turn failed".to_owned());
                events.push(Event::TurnFinished {
                    outcome: if interrupted {
                        TurnOutcome::Interrupted {
                            reason: Some(message),
                        }
                    } else {
                        TurnOutcome::Failed { message }
                    },
                });
            }
            OpenCodeEvent::SessionCompacted => events.push(Event::Compacted),
            OpenCodeEvent::SessionDeleted => events.push(Event::ThreadStopped),
            _ => {}
        }
        Ok(events)
    }
}

impl ContentPart {
    fn snapshot(self, kind: ContentKind) -> Event {
        Event::ContentUpdated {
            message_id: self.message_id,
            part_id: self.id,
            kind,
            update: TextUpdate::Snapshot(self.text),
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

#[cfg(test)]
#[path = "../../../tests/autogen/opencode_events.rs"]
mod tests;
