//! The Codex implementation of [`Harness`] over `codex app-server`, with model calls sent to the
//! [`Gateway`]. A session is the model-visible history rebuilt from the log; each Codex thread
//! lives for one model request, fed that history by `thread/inject_items`. Codex builds each
//! request with its native tools, but never runs a tool: a model result with calls is withheld
//! from it, and `tools` answers each call. Uses `contract` and `gateway`.
//!
//! Children: `state` is the session state the log rebuilds, `native` what the harness stores in
//! a log row's `native`, `tools` the native tool mapping, `release` the pinned Codex release and
//! its app-server settings, and `rpc` the app-server connection. Start at [`CodexHarness`].
//!
//! # Properties
//! - After a rollback deletes a tool result and everything after it, a session reopened from
//!   the shortened log continues from the replacement result and keeps nothing that was deleted.
//!   ([`src/harness/codex/tests.rs::real_codex_reopens_after_a_rollback`](https://github.com/jgulian/haas/blob/main/src/harness/codex/tests.rs))

mod native;
mod release;
mod rpc;
mod state;
#[cfg(test)]
mod tests;
mod tools;

use std::{
    collections::HashSet,
    path::PathBuf,
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use async_trait::async_trait;
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::sync::oneshot;

use self::{
    native::Native,
    release::{Upstream, app_server_args, check_version, classic_catalog},
    rpc::{AppServer, Incoming, ThreadEvents},
    state::{State, output_items},
    tools::{ACCEPTED, Place, Plan, Truncation},
};
use super::{
    TurnOutcome,
    contract::{Harness, LogEntry, LogRow, Request, Response, ThreadConfiguration},
    event::Event,
    gateway::{Gateway, ModelCalls},
};
use crate::tools::{
    AgentResponse, Fork, ToolCall, WorkspaceRequest, WorkspaceResult, WorkspaceTool,
};

/// The header Codex sets on model calls, naming its thread.
const THREAD_HEADER: &str = "thread-id";

pub(crate) struct CodexHarnessConfig {
    pub(crate) binary: PathBuf,
    /// Where `bun run setup` ran: the directory `release.json` names for Codex's files is
    /// relative to it.
    pub(crate) root: PathBuf,
}

pub(crate) struct CodexHarness {
    server: Arc<AppServer>,
    gateway: Gateway,
    upstream: Upstream,
    _home: TempDir,
}

pub(crate) struct CodexSession {
    tools: Vec<Value>,
    /// The names of the thread's own tools, which the client answers.
    thread_tools: HashSet<String>,
    system_prompt: Option<String>,
    state: State,
    live: Option<Live>,
    /// The result for a model request that was frozen, which the next thread asks for again.
    redrive: Option<Vec<Value>>,
}

/// A Codex thread producing the session's next model request. Dropping it without
/// [`CodexHarness::stop_thread`], as the harness manager does after a rollback, stops the
/// thread in the background.
struct Live {
    /// Taken by `stop_thread`, so the drop cleanup runs only for a thread nobody stopped.
    server: Option<Arc<AppServer>>,
    thread_id: String,
    turn_id: String,
    events: ThreadEvents,
    calls: ModelCalls,
    /// Items given to the thread before its turn: the injected history and the turn's input.
    given: usize,
    parked: Option<oneshot::Sender<Vec<Value>>>,
}

/// What watching a live thread ended with.
enum Watched {
    /// The session wrote a request and waits for it.
    Waiting,
    /// The thread is gone; the session may go on.
    Stopped,
}

impl CodexHarness {
    pub(crate) async fn start(config: CodexHarnessConfig) -> Result<Self, ()> {
        check_version(&config.binary).await?;
        let upstream = Upstream::load(&config.root)?;
        let gateway = Gateway::start(THREAD_HEADER).await?;
        let home = TempDir::new().map_err(|error| tracing::error!("Create CODEX_HOME: {error}"))?;
        let catalog = home.path().join("models.json");
        std::fs::write(&catalog, classic_catalog(&upstream.catalog).to_string())
            .map_err(|error| tracing::error!("Write the Codex model catalog: {error}"))?;
        let args = app_server_args(gateway.base_url(), &catalog);
        let server = Arc::new(AppServer::start(&config.binary, args, home.path()).await?);

        Ok(Self {
            server,
            gateway,
            upstream,
            _home: home,
        })
    }

    /// Start a thread holding `items` and a turn with `input`, which makes Codex call the model.
    async fn start_thread(
        &self,
        session: &mut CodexSession,
        items: Vec<Value>,
        input: Vec<String>,
    ) -> Result<(), ()> {
        let metadata = &session.state.metadata;
        let workspace = metadata.workspace.as_ref().ok_or_else(|| {
            tracing::error!("A Codex thread needs workspace metadata");
        })?;
        let started = self
            .server
            .call(
                "thread/start",
                json!({
                    "cwd": workspace.directory,
                    "model": metadata.model,
                    "dynamicTools": session.tools,
                    "developerInstructions": session.system_prompt,
                    "ephemeral": true,
                }),
            )
            .await?;
        let thread_id = started["thread"]["id"].as_str().ok_or(())?.to_owned();
        let events = self.server.subscribe(&thread_id);
        let calls = self.gateway.calls(&thread_id);
        let given = items.len() + input.len();
        if !items.is_empty() {
            self.server
                .call(
                    "thread/inject_items",
                    json!({ "threadId": thread_id, "items": items }),
                )
                .await?;
        }
        let input: Vec<Value> = input
            .into_iter()
            .map(|text| json!({ "type": "text", "text": text, "text_elements": [] }))
            .collect();
        let mut params = json!({ "threadId": thread_id, "input": input });
        if let Some(effort) = &session.state.metadata.reasoning_effort {
            params["effort"] = json!(effort);
        }
        let turn = self.server.call("turn/start", params).await?;
        session.live = Some(Live {
            server: Some(self.server.clone()),
            thread_id,
            turn_id: turn["turn"]["id"].as_str().ok_or(())?.to_owned(),
            events,
            calls,
            given,
            parked: None,
        });
        Ok(())
    }

    /// Let go of the live thread, if there is one.
    async fn stop_thread(&self, session: &mut CodexSession) -> Result<(), ()> {
        let Some(mut live) = session.live.take() else {
            return Ok(());
        };
        live.server = None;
        live.parked = None;
        let interrupt = self
            .server
            .call(
                "turn/interrupt",
                json!({ "threadId": live.thread_id, "turnId": live.turn_id }),
            )
            .await;
        let unsubscribe = self
            .server
            .call("thread/unsubscribe", json!({ "threadId": live.thread_id }))
            .await;
        // An interrupt fails when the turn already ended, which is fine.
        let _ = interrupt;
        unsubscribe.map(|_| ())
    }

    /// Follow the live thread until it asks for something or ends.
    async fn watch(
        &self,
        session: &mut CodexSession,
        out: &mut Vec<LogEntry>,
    ) -> Result<Watched, ()> {
        loop {
            let live = session.live.as_mut().ok_or(())?;
            let next = tokio::select! {
                call = live.calls.next() => Ok(call),
                incoming = live.events.next() => Err(incoming),
            };
            match next {
                Ok(None) | Err(None) => {
                    tracing::error!("Codex stopped serving thread {}", live.thread_id);
                    return Err(());
                }
                Ok(Some(call)) => {
                    let input = call.body["input"].as_array().cloned().ok_or_else(|| {
                        tracing::error!("Codex sent a model request without input");
                    })?;
                    let initial_context = input.len().checked_sub(live.given).ok_or_else(|| {
                        tracing::error!("Codex sent fewer input items than it was given");
                    })?;
                    if let Some(result) = session.redrive.take() {
                        // The frozen request, asked again by a rebuilt thread.
                        session.state.deliver(&result);
                        if session.state.calls.is_empty() {
                            let _ = call.reply.send(result);
                            continue;
                        }
                        self.withhold(session, &result, out).await?;
                        return Ok(Watched::Stopped);
                    }
                    session.state.pending = Some(input[initial_context..].to_vec());
                    live.parked = Some(call.reply);
                    let body = session.state.dated(call.body, initial_context);
                    out.push(Native::Model { initial_context }.into_log(None));
                    let request = Request::Model { body };
                    out.push(LogEntry::Request {
                        request,
                        native: Value::Null,
                    });
                    return Ok(Watched::Waiting);
                }
                // Codex never sees a result with calls, so it asks nothing of HaaS.
                Err(Some(Incoming::Request { id, method })) => {
                    self.server
                        .refuse(id, &format!("HaaS does not serve {method}"))
                        .await?;
                }
                Err(Some(Incoming::Notification { method, params })) => match method.as_str() {
                    "item/completed" => {
                        let native = Native::Item(params["item"].clone());
                        if let Some(event) = native.item_event() {
                            out.push(native.into_log(Some(event)));
                        }
                    }
                    "turn/completed" => {
                        let turn = &params["turn"];
                        let outcome = match turn["status"].as_str() {
                            Some("failed") => TurnOutcome::Failed {
                                message: turn["error"]["message"]
                                    .as_str()
                                    .unwrap_or("Codex failed")
                                    .to_owned(),
                            },
                            Some("interrupted") => TurnOutcome::Interrupted { reason: None },
                            _ => TurnOutcome::Completed,
                        };
                        self.stop_thread(session).await?;
                        session.state.end_turn();
                        out.push(LogEntry::Log {
                            event: Some(Event::TurnFinished { outcome }),
                            native: None,
                        });
                        return Ok(Watched::Stopped);
                    }
                    _ => {}
                },
            }
        }
    }

    /// A model result with calls: Codex must not run them, so its thread stops before it sees
    /// the result, and the harness logs the result's content and answers the calls itself.
    async fn withhold(
        &self,
        session: &mut CodexSession,
        events: &[Value],
        out: &mut Vec<LogEntry>,
    ) -> Result<(), ()> {
        self.stop_thread(session).await?;
        for item in output_items(events) {
            let native = Native::Item(item);
            if let Some(event) = native.item_event() {
                out.push(native.into_log(Some(event)));
            }
        }
        session.request_calls(&self.upstream, out)
    }
}

impl CodexSession {
    /// Answer or request every call of the last model result, all at once; the next thread gets
    /// their outputs.
    fn request_calls(&mut self, upstream: &Upstream, out: &mut Vec<LogEntry>) -> Result<(), ()> {
        let metadata = &self.state.metadata;
        let workspace = metadata.workspace.as_ref().ok_or(())?;
        let place = Place {
            directory: &workspace.directory,
            agent_names: &upstream.agent_names,
            truncation: Truncation::of(
                upstream.catalog["models"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .find(|model| model["slug"] == metadata.model.as_str()),
            ),
        };
        let now = now();
        for call in &mut self.state.calls {
            let thread_tool = self.thread_tools.contains(&call.name);
            let plan = tools::plan(
                &call.name,
                &call.arguments,
                &place,
                &self.state.agents,
                thread_tool,
            );
            let (request, context) = match plan {
                Plan::Done(output) => {
                    out.push(LogEntry::Log {
                        event: Some(call.started()),
                        native: None,
                    });
                    let finished = Event::ToolFinished {
                        call_id: call.id.clone(),
                        output: output.clone(),
                        is_error: false,
                    };
                    out.push(
                        Native::Answered {
                            call_id: call.id.clone(),
                            output: output.clone(),
                        }
                        .into_log(Some(finished)),
                    );
                    call.output = Some(output);
                    continue;
                }
                Plan::Workspace { request, context } => (
                    Request::Workspace(WorkspaceRequest {
                        tool: request,
                        checkpoint: false,
                    }),
                    context,
                ),
                Plan::Agent { request, context } => (Request::Agent(request), context),
                Plan::Question => {
                    // Answered at once; the user's answer arrives later as a message.
                    out.push(LogEntry::Log {
                        event: Some(call.started()),
                        native: None,
                    });
                    let finished = Event::ToolFinished {
                        call_id: call.id.clone(),
                        output: ACCEPTED.into(),
                        is_error: false,
                    };
                    out.push(
                        Native::Answered {
                            call_id: call.id.clone(),
                            output: ACCEPTED.into(),
                        }
                        .into_log(Some(finished)),
                    );
                    call.output = Some(ACCEPTED.into());
                    let request = Request::Client(ToolCall {
                        name: call.name.clone(),
                        arguments: serde_json::from_str(&call.arguments).unwrap_or(Value::Null),
                    });
                    (request, Value::Null)
                }
                Plan::Thread => {
                    let request = Request::Client(ToolCall {
                        name: call.name.clone(),
                        arguments: serde_json::from_str(&call.arguments).unwrap_or(Value::Null),
                    });
                    (request, Value::Null)
                }
            };
            call.requested_at = now;
            self.state.contexts.insert(call.id.clone(), context.clone());
            out.push(
                Native::Call {
                    call_id: call.id.clone(),
                    tool: call.name.clone(),
                    arguments: Value::String(call.arguments.clone()),
                    context,
                    at: now,
                }
                .into_log(Some(call.started())),
            );
            out.push(LogEntry::Request {
                request,
                native: json!(call.id),
            });
        }
        Ok(())
    }
}

#[async_trait]
impl Harness for CodexHarness {
    type Session = CodexSession;

    async fn open(
        &self,
        thread: &ThreadConfiguration,
        history: &[LogRow],
    ) -> Result<Self::Session, ()> {
        let tools: Vec<Value> = thread
            .tools
            .iter()
            .map(|tool| {
                json!({
                    "type": "function",
                    "name": tool.name,
                    "description": tool.description,
                    "inputSchema": tool.parameters,
                })
            })
            .collect();
        let mut state = State::read(history)?;
        state.metadata.model = thread.model.clone();
        state.metadata.agent = thread.agent.clone();
        state.metadata.reasoning_effort = thread.reasoning_effort.clone();
        Ok(CodexSession {
            tools,
            thread_tools: thread.tools.iter().map(|tool| tool.name.clone()).collect(),
            system_prompt: thread.system_prompt.clone(),
            state,
            live: None,
            redrive: None,
        })
    }

    async fn advance(
        &self,
        session: &mut Self::Session,
        rows: Vec<LogRow>,
    ) -> Result<Vec<LogEntry>, ()> {
        let mut out = Vec::new();
        let queued_before = session.state.queued.clone();

        for row in rows {
            let (response, responds_to) = match row.entry {
                LogEntry::Request { request, native } => {
                    session.state.requests.insert(row.id, (request, native));
                    continue;
                }
                LogEntry::Response {
                    response,
                    responds_to,
                } => (response, responds_to),
                // The session's own output, already applied.
                LogEntry::Log { .. } | LogEntry::Rollback { .. } => continue,
            };
            let target = responds_to.and_then(|id| session.state.requests.remove(&id));
            match (response, target) {
                (Response::Interrupt { .. }, _) => {
                    self.stop_thread(session).await?;
                    session.redrive = None;
                    session.state.queued.clear();
                    if session.state.in_turn {
                        let items = session.state.abort(now());
                        out.extend(session.state.log_ended());
                        let finished = Event::TurnFinished {
                            outcome: TurnOutcome::Interrupted { reason: None },
                        };
                        out.push(Native::Aborted { items }.into_log(Some(finished)));
                    }
                }
                (Response::UserMessage { text, .. }, _) => session.state.queued.push(text),
                (Response::Model { events }, Some(_)) => {
                    match session.live.as_mut().and_then(|live| live.parked.take()) {
                        Some(reply) => {
                            session.state.deliver(&events);
                            if session.state.calls.is_empty() {
                                // A dropped receiver means the call failed; the thread reports it.
                                let _ = reply.send(events);
                            } else {
                                self.withhold(session, &events, &mut out).await?;
                            }
                        }
                        None => session.redrive = Some(events),
                    }
                }
                (Response::Workspace(WorkspaceResult::Metadata(metadata)), Some(_)) => {
                    session.state.metadata.workspace = Some(metadata);
                }
                (
                    Response::Agent(AgentResponse::Message {
                        text, start_turn, ..
                    }),
                    None,
                ) => {
                    if start_turn {
                        session.state.queued.push(text);
                    } else {
                        session.state.inbox.push(tools::user_message(&text));
                    }
                }
                (Response::Agent(response), target) => {
                    if let Some((call_id, next)) = session.state.agent_answer(target, response) {
                        out.extend(session.state.request_next(call_id, next));
                    }
                }
                (response, Some(request)) => session.state.respond(request, response),
                // Late answers to requests an interrupt abandoned.
                _ => {}
            }
            out.extend(session.state.log_ended());
        }

        loop {
            if session.live.is_some() {
                if session.state.waiting_on_model() {
                    break;
                }
                match self.watch(session, &mut out).await? {
                    Watched::Waiting => break,
                    Watched::Stopped => continue,
                }
            }
            let state = &mut session.state;
            if let Some(pending) = &state.pending {
                if session.redrive.is_none() {
                    break;
                }
                let items = pending.clone();
                self.start_thread(session, items, Vec::new()).await?;
                continue;
            }
            if !state.calls.is_empty() {
                if state.calls.iter().any(|call| call.output.is_none()) {
                    break;
                }
                state.close_calls();
                let items = state.history.clone();
                let input = std::mem::take(&mut state.queued);
                self.start_thread(session, items, input).await?;
                continue;
            }
            if state.queued.is_empty() {
                break;
            }
            if state.metadata.workspace.is_none() {
                let metadata = Request::Workspace(WorkspaceRequest {
                    tool: WorkspaceTool::Metadata,
                    checkpoint: false,
                });
                if !state
                    .requests
                    .values()
                    .any(|(request, _)| *request == metadata)
                {
                    out.push(LogEntry::Request {
                        request: metadata,
                        native: Value::Null,
                    });
                }
                break;
            }
            if !state.in_turn {
                state.in_turn = true;
                out.push(LogEntry::Log {
                    event: Some(Event::TurnStarted),
                    native: None,
                });
            }
            state.history.append(&mut state.inbox);
            let items = state.history.clone();
            let input = std::mem::take(&mut state.queued);
            self.start_thread(session, items, input).await?;
        }

        if session.state.queued != queued_before {
            out.push(
                Native::Queue {
                    messages: session.state.queued.clone(),
                }
                .into_log(None),
            );
        }
        Ok(out)
    }

    async fn freeze(&self, mut session: Self::Session) -> Result<(), ()> {
        self.stop_thread(&mut session).await
    }

    /// A full fork copies the history through the thread's last finished turn, leaving out
    /// requests that turn abandoned without an answer. The open turn, which holds the spawn
    /// itself, isn't copied. A turn count can't be cut out of the log, because every model
    /// request's input holds the whole history before it.
    fn fork(history: &[LogRow], fork: Fork) -> Option<Vec<LogRow>> {
        match fork {
            Fork::None => Some(Vec::new()),
            Fork::Turns(_) => None,
            Fork::All => {
                let end = history.iter().rposition(|row| {
                    matches!(
                        row.entry,
                        LogEntry::Log {
                            event: Some(Event::TurnFinished { .. }),
                            ..
                        }
                    )
                });
                let copied = end.map_or(&history[..0], |end| &history[..=end]);
                let answered: HashSet<_> = copied
                    .iter()
                    .filter_map(|row| match row.entry {
                        LogEntry::Response { responds_to, .. } => responds_to,
                        _ => None,
                    })
                    .collect();
                Some(
                    copied
                        .iter()
                        .filter(|row| {
                            !matches!(row.entry, LogEntry::Request { .. })
                                || answered.contains(&row.id)
                        })
                        .cloned()
                        .collect(),
                )
            }
        }
    }
}

impl Drop for Live {
    fn drop(&mut self) {
        let Some(server) = self.server.take() else {
            return;
        };
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let thread_id = self.thread_id.clone();
        let turn_id = self.turn_id.clone();
        // Best effort: a failure only leaves an idle ephemeral thread in the app-server.
        runtime.spawn(async move {
            let _ = server
                .call(
                    "turn/interrupt",
                    json!({ "threadId": thread_id, "turnId": turn_id }),
                )
                .await;
            let _ = server
                .call("thread/unsubscribe", json!({ "threadId": thread_id }))
                .await;
        });
    }
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as u64)
        .unwrap_or_default()
}
