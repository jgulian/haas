//! Rebuilds an OpenCode session's state from its log: the durable events to replay and the
//! requests still open. Used by `open` in the parent module.

#[cfg(test)]
mod tests;

use std::{
    collections::{HashMap, HashSet},
    path::Path,
};

use chrono::{DateTime, Utc};
use serde_json::{Value, json};

use super::native::{Native, View};
use crate::{
    database::{EventId, ThreadId},
    harness::{
        contract::{LogEntry, LogRow, Request, Response},
        event::Event,
    },
    tools::{AgentResponse, WorkspaceMetadata, WorkspaceRequest, WorkspaceResult, WorkspaceTool},
};

/// A session's state, read back from its log.
pub(super) struct Restored {
    pub(super) events: Vec<Value>,
    pub(super) view: View,
    pub(super) requests: HashMap<EventId, (Request, Value)>,
    pub(super) requested: HashSet<String>,
    pub(super) contexts: HashMap<String, Value>,
    /// The children the session's `task` calls spawned.
    pub(super) children: HashSet<ThreadId>,
    pub(super) metadata: Option<WorkspaceMetadata>,
    /// The workspace's clock for the turn that is starting or running.
    pub(super) turn_time: Option<DateTime<Utc>>,
    pub(super) queued: Vec<String>,
    pub(super) in_turn: bool,
    /// A consumed model result whose step never reached the log; running the step again
    /// replays it.
    pub(super) redrive: Option<Vec<Value>>,
}

impl Restored {
    pub(super) fn read(history: &[LogRow]) -> Result<Self, ()> {
        let mut restored = Self {
            events: Vec::new(),
            view: View::default(),
            requests: HashMap::new(),
            requested: HashSet::new(),
            contexts: HashMap::new(),
            children: HashSet::new(),
            metadata: None,
            turn_time: None,
            queued: Vec::new(),
            in_turn: false,
            redrive: None,
        };
        for row in history {
            match &row.entry {
                LogEntry::Log { event, native } => {
                    match event {
                        Some(Event::TurnStarted) => restored.in_turn = true,
                        Some(Event::TurnFinished { .. }) => {
                            // An interrupted turn abandons whatever it still waited for.
                            restored.in_turn = false;
                            restored.turn_time = None;
                            restored.requests.retain(|_, (request, _)| {
                                matches!(
                                    request,
                                    Request::Workspace(WorkspaceRequest {
                                        tool: WorkspaceTool::Metadata,
                                        ..
                                    })
                                )
                            });
                            restored.requested.clear();
                        }
                        _ => {}
                    }
                    let Some(native) = native else {
                        continue;
                    };
                    match Native::from_value(native)? {
                        Native::Event(event) => {
                            let expected = restored.events.len() as u64;
                            if event["seq"].as_u64() != Some(expected) {
                                tracing::error!(
                                    "OpenCode history has a gap at {:?}: expected sequence {expected}",
                                    row.id
                                );
                                return Err(());
                            }
                            restored.view.apply(&event);
                            restored.events.push(event);
                            restored.redrive = None;
                        }
                        Native::Call {
                            call_id, context, ..
                        } => {
                            restored.requested.insert(call_id.clone());
                            restored.contexts.insert(call_id, context);
                        }
                        Native::Queue { messages } => restored.queued = messages,
                    }
                }
                LogEntry::Request { request, native } => {
                    // A call's request holds its call ID as `native`; a `task` call's wait
                    // follows the request that started its child.
                    if let Some(call_id) = native.as_str() {
                        restored.requested.insert(call_id.to_owned());
                    }
                    restored
                        .requests
                        .insert(row.id, (request.clone(), native.clone()));
                }
                // The deleted rows are already gone from the history.
                LogEntry::Rollback { .. } => {}
                LogEntry::Response {
                    response,
                    responds_to,
                } => {
                    let Some((_, native)) =
                        responds_to.and_then(|id| restored.requests.remove(&id))
                    else {
                        continue;
                    };
                    // A call's request holds its call ID as `native`.
                    if let Some(call_id) = native.as_str() {
                        restored.requested.remove(call_id);
                    }
                    match response {
                        Response::Workspace {
                            result: WorkspaceResult::Metadata(metadata),
                            ..
                        } => {
                            restored.metadata = Some(metadata.clone());
                        }
                        Response::Workspace {
                            result: WorkspaceResult::Clock(time),
                            ..
                        } => {
                            restored.turn_time = Some(*time);
                        }
                        Response::Model { events } => restored.redrive = Some(events.clone()),
                        Response::Agent(AgentResponse::Spawned { thread }) => {
                            restored.children.insert(*thread);
                        }
                        _ => {}
                    }
                }
            }
        }
        Ok(restored)
    }
}

/// `/sync/history` names the aggregate `aggregate_id`; `/sync/replay` wants `aggregateID`.
/// A session's info names the work directory of the server that recorded it, which is gone
/// once that server is, so it is replaced with `directory`, the replaying server's.
pub(super) fn replay_event(event: &Value, directory: &Path) -> Value {
    let mut data = event["data"].clone();
    if let Some(recorded) = data.pointer_mut("/info/directory") {
        *recorded = json!(directory);
    }
    json!({
        "id": event["id"],
        "aggregateID": event["aggregate_id"],
        "seq": event["seq"],
        "type": event["type"],
        "data": data,
    })
}
