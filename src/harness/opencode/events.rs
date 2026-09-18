use std::{
    collections::{HashMap, HashSet},
    time::Duration,
};

use anyhow::{Context, Result, anyhow, ensure};
use reqwest::Client;
use serde_json::Value;
use tokio::{sync::mpsc, time::timeout};

use crate::harness::{
    event::*,
    manager::{EventDecoder, RawEventStream},
};

use super::sse::SseReader;

pub(super) async fn subscribe(
    client: &Client,
    base: &str,
    thread_id: &str,
) -> Result<RawEventStream> {
    // Include connection and application readiness in one timeout budget.
    let (mut stream, connected) = timeout(Duration::from_secs(30), async {
        let response = client
            .get(format!("{base}/event"))
            .header(reqwest::header::ACCEPT, "text/event-stream")
            .send()
            .await?
            .error_for_status()?;
        let mut stream = SseReader::new(response)?;

        // OpenCode registers its listener before sending this readiness event.
        let connected: Value = serde_json::from_str(&stream.next().await?)?;
        Ok::<_, anyhow::Error>((stream, connected))
    })
    .await??;
    ensure!(
        connected["type"] == "server.connected",
        "Missing OpenCode event readiness"
    );

    let (sender, receiver) = mpsc::channel(64);
    let thread_id = thread_id.to_owned();

    tokio::spawn(async move {
        let result: Result<()> = async {
            loop {
                let next = tokio::select! {
                    _ = sender.closed() => return Ok(()),
                    next = stream.next() => next?,
                };
                let event: Value = serde_json::from_str(&next)?;
                ensure!(
                    event["type"] != "server.instance.disposed",
                    "OpenCode instance disposed"
                );

                if session_id(&event) != Some(thread_id.as_str()) {
                    continue;
                }

                let stopped = event["type"] == "session.deleted";
                if sender.send(Ok(event)).await.is_err() {
                    return Ok(());
                }
                if stopped {
                    return Ok(());
                }
            }
        }
        .await;

        if let Err(error) = result {
            let _ = sender
                .send(Err(anyhow!("OpenCode events: {error:#}")))
                .await;
        }
    });

    Ok(receiver)
}

#[derive(Default)]
struct Decoder {
    thread_id: String,
    messages: HashSet<String>,
    finished: HashSet<String>,
    reasoning_parts: HashSet<String>,
    text_parts: HashSet<String>,
    busy: bool,
    steps: HashMap<String, String>,
}

fn string(value: &Value, field: &str) -> Result<String> {
    value[field]
        .as_str()
        .map(str::to_owned)
        .with_context(|| format!("Missing OpenCode {field}"))
}

impl Decoder {
    fn decode(&mut self, event: &Value, thread_id: &str) -> Result<Vec<Event>> {
        let p = &event["properties"];
        if session_id(event) != Some(thread_id) {
            return Ok(vec![]);
        }

        let mut events = Vec::new();

        match event["type"].as_str() {
            Some("message.updated") => {
                let info = &p["info"];
                let message_id = string(info, "id")?;
                let role = match info["role"].as_str() {
                    Some("user") => Role::User,
                    Some("assistant") => Role::Assistant,
                    _ => return Err(anyhow!("Unknown OpenCode message role")),
                };

                if self.messages.insert(message_id.clone()) {
                    events.push(Event::MessageStarted {
                        message_id: message_id.clone(),
                        role,
                        phase: None,
                    });
                }

                if info["time"]["completed"].is_number() && self.finished.insert(message_id.clone())
                {
                    events.push(Event::MessageFinished {
                        message_id,
                        reason: info["finish"].as_str().map(str::to_owned),
                    });
                }
            }
            Some("message.part.updated") => {
                let part = &p["part"];
                // Native tool data is persisted, but display conversion is deferred.
                match part["type"].as_str() {
                    Some("text" | "reasoning") => {
                        let part_id = string(part, "id")?;
                        let kind = if part["type"] == "reasoning" {
                            self.reasoning_parts.insert(part_id.clone());
                            ContentKind::Reasoning
                        } else {
                            self.text_parts.insert(part_id.clone());
                            ContentKind::Text
                        };
                        events.push(Event::ContentUpdated {
                            message_id: string(part, "messageID")?,
                            part_id,
                            kind,
                            update: TextUpdate::Snapshot(string(part, "text")?),
                        });
                    }
                    Some("step-start") => {
                        let message_id = string(part, "messageID")?;
                        let step_id = string(part, "id")?;
                        self.steps.insert(message_id.clone(), step_id.clone());
                        events.push(Event::StepStarted {
                            message_id,
                            step_id,
                        });
                    }
                    Some("step-finish") => {
                        let t = &part["tokens"];
                        let usage = if t.is_object() {
                            Some(TokenUsage {
                                input: t["input"].as_u64().context("Missing input tokens")?,
                                output: t["output"].as_u64().context("Missing output tokens")?,
                                reasoning: t["reasoning"].as_u64(),
                                cache_read: t["cache"]["read"].as_u64(),
                                cache_write: t["cache"]["write"].as_u64(),
                            })
                        } else {
                            None
                        };
                        let message_id = string(part, "messageID")?;
                        let step_id = self
                            .steps
                            .remove(&message_id)
                            .unwrap_or(string(part, "id")?);
                        events.push(Event::StepFinished {
                            message_id,
                            step_id,
                            reason: part["reason"].as_str().map(str::to_owned),
                            usage,
                        });
                    }
                    _ => {}
                }
            }
            Some("message.part.delta") => {
                let part_id = string(p, "partID")?;
                let kind = if self.reasoning_parts.contains(&part_id) {
                    ContentKind::Reasoning
                } else if self.text_parts.contains(&part_id) {
                    ContentKind::Text
                } else {
                    return Ok(events);
                };
                if p["field"] == "text" {
                    events.push(Event::ContentUpdated {
                        message_id: string(p, "messageID")?,
                        part_id,
                        kind,
                        update: TextUpdate::Delta(string(p, "delta")?),
                    });
                }
            }
            Some("session.status") if p["status"]["type"] == "busy" => {
                if !self.busy {
                    self.busy = true;
                    events.push(Event::TurnStarted { turn_id: None });
                }
            }
            Some("session.status") if p["status"]["type"] == "idle" => self.idle(&mut events),
            Some("session.idle") => self.idle(&mut events),
            Some("session.error") => {
                self.busy = false;
                let message = p["error"]["data"]["message"]
                    .as_str()
                    .or_else(|| p["error"]["message"].as_str())
                    .unwrap_or("OpenCode turn failed")
                    .to_owned();
                events.push(Event::TurnFinished {
                    turn_id: None,
                    outcome: if p["error"]["name"] == "MessageAbortedError" {
                        TurnOutcome::Aborted {
                            reason: Some(message),
                        }
                    } else {
                        TurnOutcome::Failed { message }
                    },
                });
            }
            Some("session.compacted") => events.push(Event::Compacted),
            Some("session.deleted") => events.push(Event::ThreadStopped),
            _ => {}
        }
        Ok(events)
    }

    fn idle(&mut self, events: &mut Vec<Event>) {
        if self.busy {
            self.busy = false;
            events.push(Event::TurnFinished {
                turn_id: None,
                outcome: TurnOutcome::Completed,
            });
        }
    }
}

#[cfg(test)]
#[path = "../../../tests/autogen/opencode_events.rs"]
mod tests;

fn session_id(event: &Value) -> Option<&str> {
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
        let id = self.thread_id.clone();
        self.decode(raw, &id)
    }
}
