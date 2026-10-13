//! A running OpenCode session: what the harness knows about it between `advance` calls. Used by
//! the harness in the parent module.

use std::collections::{HashMap, HashSet};

use serde_json::{Value, json};
use tokio::task::JoinHandle;

use super::{native::View, tools::Place};
use crate::harness::{
    Metadata, TurnOutcome,
    contract::{LogEntry, Request},
    event::Event,
    gateway::{HeldCall, ModelCalls},
};
use crate::{
    database::{EventId, ModelCaller, ThreadId},
    tools::ToolCall,
};

pub(crate) struct OpenCodeSession {
    pub(super) id: String,
    /// The thread's depth in its tree; see `ThreadConfiguration::depth`.
    pub(super) depth: u32,
    /// The children the session's `task` calls spawned, which a `task_id` may resume.
    pub(super) children: HashSet<ThreadId>,
    pub(super) calls: ModelCalls,
    /// The names of the thread's own tools, which the client answers.
    pub(super) thread_tools: HashSet<String>,
    pub(super) tools: Value,
    pub(super) system_prompt: Option<String>,
    pub(super) model_calls: ModelCaller,
    pub(super) metadata: Metadata,
    /// The last durable sequence number in the log.
    pub(super) flushed: Option<u64>,
    pub(super) view: View,
    /// Each request read back from the log, with its `native`, that has no result yet and was
    /// not abandoned by an interrupt.
    pub(super) requests: HashMap<EventId, (Request, Value)>,
    /// Deferred calls that have a request and no result yet.
    pub(super) requested: HashSet<String>,
    /// What formatting each translated call's result needs, by call ID.
    pub(super) contexts: HashMap<String, Value>,
    /// User messages not sent yet: they wait for workspace metadata or a re-driven model call.
    pub(super) queued: Vec<String>,
    pub(super) in_turn: bool,
    /// The running `/continue` call; OpenCode's loop runs until it returns.
    pub(super) driver: Option<JoinHandle<Result<(), ()>>>,
    /// Messages sent while the driver ran, which its loop may have missed.
    pub(super) steered: bool,
    /// The live model call waiting for its result.
    pub(super) parked: Option<HeldCall>,
    /// The loop asks again for the logged model request a reopened session waits on, whose
    /// harness sends it itself: its call is held, not logged again.
    pub(super) reasking: bool,
    /// The result for a model call that was frozen, which the next step asks for again.
    pub(super) redrive: Option<Vec<Value>>,
}

impl OpenCodeSession {
    /// The session's OpenCode metadata record, which the thread plugin reads. It holds the
    /// environment once the workspace has answered the turn's requests.
    pub(super) fn thread_metadata(&self) -> Value {
        let mut thread = json!({ "tools": self.tools });
        if let (Some(metadata), Some(time)) = (&self.metadata.workspace, self.metadata.turn_time) {
            // "Today's date" as JavaScript's `toDateString` prints it, such as `Wed Sep 30 2026`,
            // from the turn's time in UTC rather than this host's clock.
            let date = time.format("%a %b %d %Y").to_string();
            thread["environment"] = json!({
                "directory": metadata.directory,
                "worktree": metadata.git_root.as_ref().unwrap_or(&metadata.directory),
                "is_git_repo": metadata.git_root.is_some(),
                "platform": metadata.platform,
                "date": date,
            });
        }
        json!({ "haas_thread": thread })
    }

    /// The request for a call to one of the thread's own tools.
    pub(super) fn thread_tool_request(&self, tool: &str, input: &Value) -> Result<Request, ()> {
        if !self.thread_tools.contains(tool) {
            tracing::error!("OpenCode called {tool}, which the thread does not define");
            return Err(());
        }
        Ok(Request::Client(ToolCall {
            name: tool.to_owned(),
            arguments: input.clone(),
        }))
    }

    /// Where the thread's tools act, from its workspace metadata.
    pub(super) fn place(&self) -> Result<Place<'_>, ()> {
        let metadata = self.metadata.workspace.as_ref().ok_or_else(|| {
            tracing::error!("A tool call needs workspace metadata first");
        })?;
        Ok(Place {
            directory: &metadata.directory,
            worktree: metadata.git_root.as_ref().unwrap_or(&metadata.directory),
            loaded: self.view.loaded(),
        })
    }

    pub(super) fn waiting_on_calls(&self) -> bool {
        !self.requested.is_empty()
    }

    pub(super) fn finish_turn(&mut self, out: &mut Vec<LogEntry>, outcome: TurnOutcome) {
        self.in_turn = false;
        self.metadata.turn_time = None;
        out.push(LogEntry::Log {
            event: Some(Event::TurnFinished { outcome }),
            native: None,
        });
    }

    /// A live model call is held, or a model request read from the log has no result yet.
    pub(super) fn waiting_on_model(&self) -> bool {
        self.parked.is_some()
            || self
                .requests
                .values()
                .any(|(request, _)| matches!(request, Request::Model { .. }))
    }
}

impl Drop for OpenCodeSession {
    // A session dropped without `freeze`, as after a rollback, stops waiting for its loop. The
    // loop itself ends when its model call fails, and the next `open` removes the native session;
    // cleaning up here instead could remove a session that a newer `open` just replayed.
    fn drop(&mut self) {
        if let Some(driver) = &self.driver {
            driver.abort();
        }
    }
}
