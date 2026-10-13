//! The Codex implementation of [`Harness`] over `codex app-server`, with model calls sent to the
//! [`Gateway`]. A session is the model-visible history rebuilt from the log; each Codex thread
//! lives for one model request, fed that history by `thread/inject_items`. Codex builds each
//! request with its native tools, but never runs a tool: a model result with calls is withheld
//! from it, `tools` answers each call, and `code_mode` runs `exec` scripts. Uses `contract` and
//! `gateway`.
//!
//! Codex never sees a withheld result's token usage, so it can't compact the history itself.
//! Instead, when the last result counted at least the model's compaction limit
//! ([`Upstream::compact_limit`]), the turn's next thread first runs Codex's own compaction
//! (`thread/compact/start`), whose model request goes through the gateway like any other; the
//! thread's next request then holds the compacted history, which the log keeps from there on.
//!
//! # Deviations
//! HaaS, not Codex, compares the usage with the limit, and only after a result whose calls it
//! answered. Codex compacts with its manual compaction, which under the `haas` provider is
//! local compaction, and puts its initial context after the summary rather than before the
//! last user message as its mid-turn compaction does.
//!
//! Children: `state` is the session state the log rebuilds, `native` what the harness stores in
//! a log row's `native`, `tools` the native tool mapping, `code_mode` the `exec` cells, `probe`
//! the code-mode host that lists `exec`'s tools, `release` the pinned Codex release and its
//! app-server settings, and `rpc` the app-server connection. Start at [`CodexHarness`].
//!
//! A model request, end to end. Codex sends its call to the gateway, signed with its login when
//! the harness manager has one, and the session holds it while the log carries the request. Who
//! answers it is the thread's [`crate::database::ModelCaller`].
//!
//! ```mermaid
//! sequenceDiagram
//!     participant CX as Codex app-server
//!     participant GW as Gateway
//!     participant H as Codex harness
//!     participant HM as Harness manager
//!     participant DB as Database
//!     participant WS as Workspace service
//!     participant API
//!     participant SDK
//!     participant UP as Upstream endpoint
//!     H->>CX: thread/start, thread/inject_items with the history, turn/start
//!     CX->>GW: POST /v1/responses, signed from auth.json, with thread-id
//!     GW->>H: hold the call, keeping its headers
//!     H-->>HM: a model request with the body, dated by the workspace's clock
//!     HM->>DB: commit the request, behind a checkpoint request when one is needed
//!     opt model consistency is on and an earlier workspace result is speculative
//!         WS->>DB: take the checkpoint request
//!         WS->>WS: save the VM and upload the save
//!         WS->>DB: answer it, moving checkpoint_through past the result
//!     end
//!     alt model_calls is client
//!         API->>DB: the responder finds the request pending
//!         API->>SDK: send it over the /responder websocket
//!         SDK->>API: the model's events
//!         API->>DB: write the response row
//!     else model_calls is harness
//!         opt the session was reopened from the log
//!             H->>CX: start a thread with the request's input
//!             CX->>GW: ask again, held without logging a second request
//!         end
//!         HM->>DB: poll until the request is pending
//!         HM->>H: native_call, the held call's URL and headers
//!         HM->>UP: POST the logged body with those headers
//!         UP-->>HM: the server-sent events
//!         HM->>DB: append the events as the response row
//!     end
//!     HM->>DB: read the response row
//!     HM->>H: advance with it
//!     alt the result has no tool calls
//!         H->>GW: answer the held call
//!         GW-->>CX: stream the events
//!     else the result has tool calls
//!         H->>CX: stop the thread, which never sees the result
//!     end
//! ```
//!
//! # Properties
//! - After a rollback deletes a tool result and everything after it, a session reopened from
//!   the shortened log continues from the replacement result and keeps nothing that was deleted.
//!   ([`src/harness/codex/tests.rs::real_codex_reopens_after_a_rollback`](https://github.com/jgulian/haas/blob/main/src/harness/codex/tests.rs))
//! - Two independent copies of a thread forked while an `exec` cell waits on a nested call, each
//!   with its own database, harness manager and Codex app-server, given the same answers, end
//!   with the same log, apart from the fields each run measures or Codex generates for itself.
//!   ([`src/harness/manager/tests.rs::real_codex_forks_of_a_suspended_exec_cell_finish_identically`](https://github.com/jgulian/haas/blob/main/src/harness/manager/tests.rs))
//! - A turn whose last result counted at least the model's compaction limit compacts the history
//!   before its next request, and a session reopened from the log, during or after the
//!   compaction, continues from the compacted history.
//!   ([`src/harness/codex/tests.rs::real_codex_compacts_past_the_limit_and_reopens_from_the_summary`](https://github.com/jgulian/haas/blob/main/src/harness/codex/tests.rs))

mod code_mode;
mod native;
mod probe;
mod release;
mod rpc;
mod state;
#[cfg(test)]
mod tests;
mod tools;

use std::{collections::HashSet, path::PathBuf, sync::Arc};

use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{Value, json};
use tempfile::TempDir;
use tracing::instrument;

use self::{
    code_mode::{Happened, NestedTool},
    native::{Awaiting, Native},
    probe::{Probe, exec_call_events},
    release::{Upstream, app_server_args, check_version},
    rpc::{AppServer, Incoming, ThreadEvents},
    state::{Compaction, State, output_items, without},
    tools::{ACCEPTED, Images, NestedPlan, Place, Plan, Truncation, WaitOutcome},
};
use super::{
    TurnOutcome,
    contract::{
        Advanced, Harness, LogEntry, LogRow, NativeCall, Request, Response, ThreadConfiguration,
    },
    event::Event,
    gateway::{Gateway, HeldCall, ModelCalls},
    image::Image,
};
use crate::database::ModelCaller;
use crate::file_store::FileStore;
use crate::harness::contract::ToolResult;
use crate::timing::{CODEX_PROBE_TIMEOUT, unix_millis};
use crate::tools::{AgentResponse, Fork, ToolCall, WorkspaceRequest, WorkspaceResult};

/// The header Codex sets on model calls, naming its thread.
const THREAD_HEADER: &str = "thread-id";

pub(crate) struct CodexHarnessConfig {
    /// A codex-cli to run instead of the build setup fetched into `root`; it must be the same
    /// pinned version.
    pub(crate) binary: Option<PathBuf>,
    /// Where `bun run setup` ran: the directory `release.json` names for Codex's files is
    /// relative to it.
    pub(crate) root: PathBuf,
    /// Where the workspace copies the files `view_image` reads, and their prepared images go.
    pub(crate) file_store: Arc<dyn FileStore>,
    /// The `auth.json` of a `codex login`, which Codex signs the model calls threads make
    /// themselves with, and refreshes in place.
    pub(crate) auth: Option<PathBuf>,
    /// The base URL Codex's provider would send those calls to, such as the ChatGPT Codex
    /// Responses API's.
    pub(crate) model_url: String,
}

pub(crate) struct CodexHarness {
    server: Arc<AppServer>,
    gateway: Gateway,
    /// The Responses API endpoint of the model calls threads make themselves.
    responses_url: String,
    probe: Probe,
    upstream: Upstream,
    file_store: Arc<dyn FileStore>,
    _home: TempDir,
}

pub(crate) struct CodexSession {
    tools: Vec<Value>,
    /// The names of the thread's own tools, which the client answers.
    thread_tools: HashSet<String>,
    system_prompt: Option<String>,
    model_calls: ModelCaller,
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
    /// The running turn, once Codex names it: a compaction's turn is named only by its
    /// `turn/started` notification.
    turn_id: Option<String>,
    events: ThreadEvents,
    calls: ModelCalls,
    /// Items given to the thread that follow Codex's initial context in its model request: the
    /// injected history and the turn's input, or after a compaction only the turn's input.
    given: usize,
    /// The thread's turn compacts its history (`thread/compact/start`) before the model request
    /// that the session waits for.
    compacting: bool,
    /// Once the thread compacted its history, the length of Codex's initial context, which its
    /// next model request puts after the compacted history.
    compacted: Option<usize>,
    parked: Option<HeldCall>,
    /// The thread asks again for the logged model request a reopened session waits on, whose
    /// harness sends it itself: its call is held, not logged again.
    reasking: bool,
}

/// What a new Codex thread does once it holds the history.
enum Start {
    /// Start a turn with this input, which makes Codex call the model.
    Turn(Vec<String>),
    /// Compact the history first, then start a turn with the input queued by then.
    Compact,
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
        let binary = config
            .binary
            .unwrap_or_else(|| release::binary(&config.root));
        check_version(&binary).await?;
        let upstream = Upstream::load(&config.root)?;
        let gateway = Gateway::start(THREAD_HEADER).await?;
        let probe = Probe::start().await?;
        let home = TempDir::new().map_err(|error| tracing::error!("Create CODEX_HOME: {error}"))?;
        let catalog = home.path().join("models.json");
        std::fs::write(&catalog, upstream.catalog.to_string())
            .map_err(|error| tracing::error!("Write the Codex model catalog: {error}"))?;
        if let Some(auth) = &config.auth {
            // A link, so Codex's token refreshes, written in place, reach the login's own file.
            let auth = std::path::absolute(auth)
                .map_err(|error| tracing::error!("Find {}: {error}", auth.display()))?;
            std::os::unix::fs::symlink(&auth, home.path().join("auth.json"))
                .map_err(|error| tracing::error!("Link {}: {error}", auth.display()))?;
        }
        let args = app_server_args(
            gateway.base_url(),
            &catalog,
            probe.url(),
            config.auth.is_some(),
        );
        let server = Arc::new(AppServer::start(&binary, args, home.path()).await?);

        Ok(Self {
            server,
            gateway,
            responses_url: format!("{}/responses", config.model_url),
            probe,
            upstream,
            file_store: config.file_store,
            _home: home,
        })
    }

    /// Start a thread holding `items` that goes on as `start` says.
    async fn start_thread(
        &self,
        session: &mut CodexSession,
        items: Vec<Value>,
        start: Start,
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
        let given = items.len();
        if !items.is_empty() {
            self.server
                .call(
                    "thread/inject_items",
                    json!({ "threadId": thread_id, "items": items }),
                )
                .await?;
        }
        let live = session.live.insert(Live {
            server: Some(self.server.clone()),
            thread_id,
            turn_id: None,
            events,
            calls,
            given,
            compacting: false,
            compacted: None,
            parked: None,
            reasking: false,
        });
        match start {
            Start::Turn(input) => self.start_turn(live, &session.state, input).await,
            Start::Compact => {
                live.compacting = true;
                // The compaction's request also holds Codex's compaction prompt.
                live.given += 1;
                self.server
                    .call(
                        "thread/compact/start",
                        json!({ "threadId": live.thread_id }),
                    )
                    .await
                    .map(|_| ())
            }
        }
    }

    /// Start a turn on `live` with `input`, which makes Codex call the model.
    async fn start_turn(
        &self,
        live: &mut Live,
        state: &State,
        input: Vec<String>,
    ) -> Result<(), ()> {
        live.given += input.len();
        let input: Vec<Value> = input
            .into_iter()
            .map(|text| json!({ "type": "text", "text": text, "text_elements": [] }))
            .collect();
        let mut params = json!({ "threadId": live.thread_id, "input": input });
        if let Some(effort) = &state.metadata.reasoning_effort {
            params["effort"] = json!(effort);
        }
        let turn = self.server.call("turn/start", params).await?;
        live.turn_id = Some(turn["turn"]["id"].as_str().ok_or(())?.to_owned());
        Ok(())
    }

    /// Let go of the live thread, if there is one.
    async fn stop_thread(&self, session: &mut CodexSession) -> Result<(), ()> {
        let Some(mut live) = session.live.take() else {
            return Ok(());
        };
        live.server = None;
        live.parked = None;
        let interrupt = match &live.turn_id {
            Some(turn_id) => {
                self.server
                    .call(
                        "turn/interrupt",
                        json!({ "threadId": live.thread_id, "turnId": turn_id }),
                    )
                    .await
            }
            None => Ok(Value::Null),
        };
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
                    let context = input.len().checked_sub(live.given).ok_or_else(|| {
                        tracing::error!("Codex sent fewer input items than it was given");
                    })?;
                    if live.compacting {
                        live.compacted = Some(context);
                        if let Some(Compaction::Answered(result)) = &session.state.compaction {
                            // The logged compaction, asked again by a rebuilt thread.
                            call.held.answer(result.clone());
                            continue;
                        }
                        live.parked = Some(call.held);
                        if std::mem::take(&mut live.reasking) {
                            return Ok(Watched::Waiting);
                        }
                        session.state.compaction = Some(Compaction::Requested);
                        let body = session.state.dated(call.body, 0..context);
                        let marker = Native::Compact {
                            initial_context: context,
                        };
                        out.push(marker.into_log(None));
                        out.push(LogEntry::Request {
                            request: Request::Model { body },
                            native: Value::Null,
                        });
                        return Ok(Watched::Waiting);
                    }
                    // After a compaction, Codex's initial context follows the compacted history.
                    let (initial_context, compacted) = match live.compacted {
                        Some(initial_context) => {
                            let compacted =
                                context.checked_sub(initial_context).ok_or_else(|| {
                                    tracing::error!("Codex sent less than its initial context");
                                })?;
                            (initial_context, compacted)
                        }
                        None => (context, 0),
                    };
                    let range = compacted..compacted + initial_context;
                    if let Some(result) = session.redrive.take() {
                        // The frozen request, asked again by a rebuilt thread.
                        session.state.deliver(&result);
                        if session.state.calls.is_empty() {
                            call.held.answer(result);
                            continue;
                        }
                        self.withhold(session, &result, out).await?;
                        return Ok(Watched::Stopped);
                    }
                    live.parked = Some(call.held);
                    if std::mem::take(&mut live.reasking) {
                        return Ok(Watched::Waiting);
                    }
                    session.state.pending = without(&input, range.clone());
                    session.state.compaction = None;
                    let body = session.state.dated(call.body, range);
                    let marker = Native::Model {
                        initial_context,
                        compacted,
                    };
                    out.push(marker.into_log(None));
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
                    "turn/started" => {
                        live.turn_id = params["turn"]["id"].as_str().map(str::to_owned);
                    }
                    // The compaction is done: the thread now holds the compacted history.
                    "turn/completed"
                        if live.compacting && params["turn"]["status"] == "completed" =>
                    {
                        live.compacting = false;
                        if live.compacted.is_none() {
                            tracing::error!("Codex compacted without calling the model");
                            return Err(());
                        }
                        live.given = 0;
                        let input = std::mem::take(&mut session.state.queued);
                        self.start_turn(live, &session.state, input).await?;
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
        let execs = session.state.calls.iter().any(|call| call.tool() == "exec");
        if execs && session.state.cells.tools().is_none() {
            let metadata = &session.state.metadata;
            let directory = metadata.workspace.as_ref().ok_or(())?.directory.clone();
            let thread = json!({
                "cwd": directory,
                "model": metadata.model,
                "dynamicTools": session.tools,
                "developerInstructions": session.system_prompt,
                "ephemeral": true,
            });
            let tools = self.probe_tools(thread).await?;
            session.state.cells.set_tools(tools);
        }
        session.request_calls(&self.upstream, out)
    }

    /// The nested tools Codex's `exec` offers a session, exactly as native code mode exposes
    /// them: a throwaway thread started with `thread` (the session's `thread/start` parameters)
    /// is answered with an `exec` call, and the code-mode host reads the tools from the `Execute`
    /// request Codex sends.
    ///
    /// # Errors
    /// Fails when the app server fails or the throwaway thread ends without listing them. The
    /// session is then dropped and reopened from the log, which probes again. Codex not listing
    /// them within [`CODEX_PROBE_TIMEOUT`] panics instead.
    async fn probe_tools(&self, thread: Value) -> Result<Vec<NestedTool>, ()> {
        let started = self.server.call("thread/start", thread).await?;
        let thread_id = started["thread"]["id"].as_str().ok_or(())?.to_owned();
        let mut events = self.server.subscribe(&thread_id);
        let mut calls = self.gateway.calls(&thread_id);
        let call_id = format!("call_haas_probe_{}", uuid::Uuid::new_v4().simple());
        let mut listed = self.probe.expect(&call_id);
        let input =
            json!([{ "type": "text", "text": "List the exec tools.", "text_elements": [] }]);
        let turn = self
            .server
            .call(
                "turn/start",
                json!({ "threadId": thread_id, "input": input }),
            )
            .await;
        let watched = async {
            let mut answered = false;
            loop {
                tokio::select! {
                    tools = &mut listed => return tools.map_err(|_| ()),
                    call = calls.next() => match call {
                        // Later calls are dropped, which fails them.
                        Some(call) if !answered => {
                            answered = true;
                            call.held.answer(exec_call_events(&call_id));
                        }
                        Some(_) => {}
                        None => return Err(()),
                    },
                    incoming = events.next() => match incoming {
                        Some(Incoming::Request { id, method }) => {
                            self.server.refuse(id, &format!("HaaS does not serve {method}")).await?;
                        }
                        Some(Incoming::Notification { method, .. }) if method == "turn/completed" => {
                            return Err(());
                        }
                        Some(Incoming::Notification { .. }) => {}
                        None => return Err(()),
                    },
                }
            }
        };
        let tools = match turn {
            Ok(_) => tokio::time::timeout(CODEX_PROBE_TIMEOUT, watched)
                .await
                .unwrap_or_else(|_| {
                    panic!(
                        "Codex did not list the exec tools for thread {thread_id} within {} \
                         seconds",
                        CODEX_PROBE_TIMEOUT.as_secs()
                    )
                }),
            Err(()) => Err(()),
        };
        if tools.is_err() {
            tracing::error!("Codex did not list the exec tools for thread {thread_id}");
        }
        self.probe.forget(&call_id);
        if let Ok(turn) = &turn {
            let _ = self
                .server
                .call(
                    "turn/interrupt",
                    json!({ "threadId": thread_id, "turnId": turn["turn"]["id"] }),
                )
                .await;
        }
        let _ = self
            .server
            .call("thread/unsubscribe", json!({ "threadId": thread_id }))
            .await;
        tools
    }
}

impl CodexSession {
    /// Where tools act for `model`: the workspace `directory`, Codex's subagent names, and the
    /// model's output budget and image input.
    fn place<'a>(model: &str, directory: &'a str, upstream: &'a Upstream) -> Place<'a> {
        let entry = upstream.model(model);
        Place {
            directory,
            agent_names: &upstream.agent_names,
            truncation: Truncation::of(entry),
            images: Images::of(entry),
        }
    }

    fn directory(&self) -> Result<String, ()> {
        let workspace = self.state.metadata.workspace.as_ref().ok_or(())?;
        Ok(workspace.directory.clone())
    }

    /// Answer or request every call of the last model result, all at once; the next thread gets
    /// their outputs.
    fn request_calls(&mut self, upstream: &Upstream, out: &mut Vec<LogEntry>) -> Result<(), ()> {
        let directory = self.directory()?;
        let place = Self::place(&self.state.metadata.model, &directory, upstream);
        let now = unix_millis();
        for index in 0..self.state.calls.len() {
            let call = &mut self.state.calls[index];
            let tool = call.tool();
            if tool == "exec" || tool == "wait" {
                call.requested_at = now;
                let marker = Native::Call {
                    call_id: call.id.clone(),
                    tool: tool.clone(),
                    arguments: Value::String(call.arguments.clone()),
                    context: Value::Null,
                    at: now,
                };
                out.push(marker.into_log(Some(call.started())));
                let (call_id, arguments, custom) =
                    (call.id.clone(), call.arguments.clone(), call.custom);
                let started = if tool == "exec" {
                    self.state
                        .cells
                        .start(&call_id, &arguments, custom, now, out)
                        .map(|()| Vec::new())
                } else {
                    self.state.cells.wait(&call_id, &arguments, now, out)
                };
                match started {
                    Ok(happened) => self.happen(happened, &directory, upstream, now, out),
                    Err(error) => self.answer_now(&call_id, error, true, out),
                }
                continue;
            }
            let thread_tool = call.namespace.is_none() && self.thread_tools.contains(&call.name);
            let plan = tools::plan(
                &tool,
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
                    let call_id = call.id.clone();
                    self.answer_now(&call_id, output, false, out);
                    continue;
                }
                Plan::Sleep { .. } => {
                    call.requested_at = now;
                    let marker = Native::Call {
                        call_id: call.id.clone(),
                        tool: tool.clone(),
                        arguments: Value::String(call.arguments.clone()),
                        context: Value::Null,
                        at: now,
                    };
                    out.push(marker.into_log(Some(call.started())));
                    // Codex ends the sleep at once when input is already waiting.
                    if !self.state.queued.is_empty() {
                        let call_id = call.id.clone();
                        self.answer_now(&call_id, tools::sleep_output(now, now, true), false, out);
                    }
                    continue;
                }
                Plan::Workspace { request, context } => (
                    Request::Workspace(WorkspaceRequest {
                        tool: request,
                        checkpoint: false,
                    }),
                    context,
                ),
                // Codex's v2 wait ends at once on input or a mailbox message already waiting.
                Plan::Agent { context, .. }
                    if tool == "collaboration.wait_agent"
                        && !(self.state.queued.is_empty() && self.state.inbox.is_empty()) =>
                {
                    out.push(LogEntry::Log {
                        event: Some(call.started()),
                        native: None,
                    });
                    let outcome = if self.state.queued.is_empty() {
                        WaitOutcome::Activity
                    } else {
                        WaitOutcome::Steered
                    };
                    let call_id = call.id.clone();
                    self.answer_now(&call_id, tools::wait_result(&context, outcome), false, out);
                    continue;
                }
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
                    call.output = Some(Value::String(ACCEPTED.into()));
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

    /// Answer call `call_id` now with text, logged so the log rebuilds it.
    fn answer_now(
        &mut self,
        call_id: &str,
        output: String,
        is_error: bool,
        out: &mut Vec<LogEntry>,
    ) {
        let finished = Event::ToolFinished {
            call_id: call_id.to_owned(),
            output: output.clone(),
            is_error,
        };
        out.push(
            Native::Answered {
                call_id: call_id.to_owned(),
                output: output.clone(),
            }
            .into_log(Some(finished)),
        );
        self.state.set_output(call_id, Value::String(output));
    }

    /// Act on what cells did: set call outputs, queue notifications, and request nested calls
    /// while a turn runs. Calls made outside a turn wait for [`CodexSession::release_held`].
    fn happen(
        &mut self,
        happened: Vec<Happened>,
        directory: &str,
        upstream: &Upstream,
        now: u64,
        out: &mut Vec<LogEntry>,
    ) {
        for next in happened {
            match next {
                Happened::Output { call_id, output } => self.state.set_output(&call_id, output),
                Happened::Notify(item) => self.state.inbox.push(item),
                Happened::Call { cell, id } if self.state.in_turn => {
                    self.request_nested(cell, &id, directory, upstream, now, out);
                }
                Happened::Call { .. } => {}
            }
        }
    }

    /// Request a cell's nested call, or answer it at once.
    fn request_nested(
        &mut self,
        cell: u64,
        id: &str,
        directory: &str,
        upstream: &Upstream,
        now: u64,
        out: &mut Vec<LogEntry>,
    ) {
        let place = Self::place(&self.state.metadata.model, directory, upstream);
        let Some((tool, input)) = self.state.cells.call(cell, id) else {
            return;
        };
        let thread_tool = tool.namespace.is_none() && self.thread_tools.contains(&tool.tool);
        let (request, context) = match tools::plan_nested(tool, input, &place, thread_tool) {
            Err(error) => {
                self.state.cells.deliver(cell, id, Err(error), now, out);
                return;
            }
            Ok(NestedPlan::Workspace { request, context }) => (
                Request::Workspace(WorkspaceRequest {
                    tool: request,
                    checkpoint: false,
                }),
                context,
            ),
            Ok(NestedPlan::Thread(call)) => (Request::Client(call), Value::Null),
        };
        self.state.cells.request(cell, id, context, out);
        out.push(LogEntry::Request {
            request,
            native: Awaiting::Nested {
                cell,
                tool: id.to_owned(),
            }
            .native(),
        });
    }

    /// Request the nested calls cells made while no turn ran.
    fn release_held(&mut self, upstream: &Upstream, out: &mut Vec<LogEntry>) -> Result<(), ()> {
        let directory = self.directory()?;
        let now = unix_millis();
        for (cell, id) in self.state.cells.held() {
            self.request_nested(cell, &id, &directory, upstream, now, out);
        }
        Ok(())
    }

    /// A nested call's answer, as the script's promise gets it in the next batch.
    ///
    /// # Errors
    /// Fails when the file store can't give back the image a `view_image` call read.
    async fn nested_answer(
        &mut self,
        cell: u64,
        id: &str,
        response: Response,
        store: &dyn FileStore,
        out: &mut Vec<LogEntry>,
    ) -> Result<(), ()> {
        let Some((tool, context)) = self.state.cells.requested(cell, id) else {
            return Ok(());
        };
        let (tool, context) = (tool.clone(), context.clone());
        let context = &context;
        let result = match response {
            Response::Workspace {
                result: WorkspaceResult::Command(result),
                ..
            } => tools::finish_nested_workspace(&tool.tool, context, Ok(result)),
            Response::Workspace {
                result: WorkspaceResult::Error(error),
                ..
            } => tools::finish_nested_workspace(&tool.tool, context, Err(error)),
            Response::Workspace {
                result: WorkspaceResult::FileError(refused),
                ..
            } => Err(tools::refused_image(context, refused)),
            Response::Workspace {
                result: WorkspaceResult::Clock(time),
                ..
            } => Ok(tools::current_time(time)),
            Response::Workspace {
                result: WorkspaceResult::File { key, size },
                ..
            } => match tools::oversized_image(context, size) {
                Some(error) => Err(error),
                None => {
                    let image = Image::read(store, &key, tools::image_mode(context)).await?;
                    tools::view_image_result(context, image)
                }
            },
            Response::Client(ToolResult::Output(text) | ToolResult::Error(text)) => {
                Ok(Value::String(text).to_string())
            }
            other => Err(format!(
                "{} received an unexpected answer: {other:?}",
                tool.tool
            )),
        };
        self.state
            .cells
            .deliver(cell, id, result, unix_millis(), out);
        Ok(())
    }

    /// Run what cells queued in earlier batches (see [`code_mode::Cells::run`]) and act on it.
    ///
    /// # Errors
    /// Fails when the host cannot start a cell's thread.
    async fn run_cells(&mut self, upstream: &Upstream, out: &mut Vec<LogEntry>) -> Result<(), ()> {
        let now = unix_millis();
        let in_turn = self.state.in_turn;
        let happened = self
            .state
            .cells
            .run(now, in_turn, out)
            .await
            .map_err(|error| tracing::error!("Run exec cells: {error}"))?;
        if let Ok(directory) = self.directory() {
            self.happen(happened, &directory, upstream, now, out);
        }
        Ok(())
    }

    /// Move whatever time moves: end due sleeps, queue cells' due timers and yield observers
    /// whose deadline passed.
    fn tick(&mut self, upstream: &Upstream, out: &mut Vec<LogEntry>) {
        let now = unix_millis();
        let due: Vec<(String, u64)> = self
            .sleeps()
            .into_iter()
            .filter(|(_, at, deadline)| *deadline <= now && *at <= now)
            .map(|(call_id, at, _)| (call_id, at))
            .collect();
        for (call_id, at) in due {
            self.answer_now(&call_id, tools::sleep_output(at, now, false), false, out);
        }
        let happened = self.state.cells.tick(now, out);
        if let Ok(directory) = self.directory() {
            self.happen(happened, &directory, upstream, now, out);
        }
    }

    /// New input ends every open sleep, as Codex's `clock.sleep` does.
    fn interrupt_sleeps(&mut self, out: &mut Vec<LogEntry>) {
        let now = unix_millis();
        for (call_id, at, _) in self.sleeps() {
            self.answer_now(&call_id, tools::sleep_output(at, now, true), false, out);
        }
    }

    /// New input ends every open v2 `wait_agent`, as Codex's does; the wait's own answer, when
    /// it comes, is dropped.
    fn interrupt_waits(&mut self, out: &mut Vec<LogEntry>) {
        let waits: Vec<(String, String)> = self
            .state
            .calls
            .iter()
            .filter(|call| call.output.is_none() && call.tool() == "collaboration.wait_agent")
            .filter_map(|call| {
                let context = self.state.contexts.get(&call.id)?;
                Some((
                    call.id.clone(),
                    tools::wait_result(context, WaitOutcome::Steered),
                ))
            })
            .collect();
        for (call_id, output) in waits {
            self.answer_now(&call_id, output, false, out);
        }
    }

    /// Open `clock.sleep` calls: call ID, start and end.
    fn sleeps(&self) -> Vec<(String, u64, u64)> {
        self.state
            .calls
            .iter()
            .filter(|call| call.output.is_none() && call.tool() == "clock.sleep")
            .filter_map(|call| {
                let deadline = tools::sleep_deadline(&call.arguments, call.requested_at)?;
                Some((call.id.clone(), call.requested_at, deadline))
            })
            .collect()
    }
}

#[async_trait]
impl Harness for CodexHarness {
    type Session = CodexSession;

    #[instrument(skip_all)]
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
        let mut state = State::read(history, thread.name.as_deref(), &*self.file_store).await?;
        state.metadata.model = thread.model.clone();
        state.metadata.agent = thread.agent.clone();
        state.metadata.reasoning_effort = thread.reasoning_effort.clone();
        Ok(CodexSession {
            tools,
            thread_tools: thread.tools.iter().map(|tool| tool.name.clone()).collect(),
            system_prompt: thread.system_prompt.clone(),
            model_calls: thread.model_calls,
            state,
            live: None,
            redrive: None,
        })
    }

    #[instrument(skip_all)]
    async fn advance(
        &self,
        session: &mut Self::Session,
        rows: Vec<LogRow>,
    ) -> Result<Advanced, ()> {
        let mut out = Vec::new();
        let queued_before = session.state.queued.clone();
        session.run_cells(&self.upstream, &mut out).await?;

        for row in rows {
            let (response, responds_to) = match row.entry {
                LogEntry::Request { request, native } => {
                    let awaiting = Awaiting::read(&native);
                    session.state.requests.insert(row.id, (request, awaiting));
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
                    session.state.cells.drop_observers();
                    if session.state.in_turn {
                        let items = session.state.abort(unix_millis());
                        out.extend(session.state.log_ended());
                        let finished = Event::TurnFinished {
                            outcome: TurnOutcome::Interrupted { reason: None },
                        };
                        out.push(Native::Aborted { items }.into_log(Some(finished)));
                    }
                }
                (Response::UserMessage { text, .. }, _) => {
                    session.state.queued.push(text);
                    if session.state.in_turn {
                        session.interrupt_sleeps(&mut out);
                        session.interrupt_waits(&mut out);
                    }
                }
                (Response::Model { events }, Some(_)) if session.state.compaction.is_some() => {
                    match session.live.as_mut().and_then(|live| live.parked.take()) {
                        // Codex compacts the history with the result.
                        Some(held) => held.answer(events),
                        None => session.state.compaction = Some(Compaction::Answered(events)),
                    }
                }
                (Response::Model { events }, Some(_)) => {
                    match session.live.as_mut().and_then(|live| live.parked.take()) {
                        Some(held) => {
                            session.state.deliver(&events);
                            if session.state.calls.is_empty() {
                                held.answer(events);
                            } else {
                                self.withhold(session, &events, &mut out).await?;
                            }
                        }
                        None => session.redrive = Some(events),
                    }
                }
                (
                    Response::Workspace {
                        result: WorkspaceResult::Metadata(metadata),
                        ..
                    },
                    Some(_),
                ) => {
                    session.state.metadata.workspace = Some(metadata);
                }
                // A script's clock call has a `native`; the turn's own has none.
                (
                    Response::Workspace {
                        result: WorkspaceResult::Clock(time),
                        ..
                    },
                    Some((_, None)),
                ) => {
                    session.state.metadata.turn_time = Some(time);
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
                (response, Some((_, Some(Awaiting::Nested { cell, tool })))) => {
                    session
                        .nested_answer(cell, &tool, response, &*self.file_store, &mut out)
                        .await?;
                }
                (response, Some(request)) => session.state.respond(request, response),
                // Late answers to requests an interrupt abandoned.
                _ => {}
            }
            session.state.read_images(&*self.file_store).await?;
            out.extend(session.state.log_ended());
        }
        session.tick(&self.upstream, &mut out);

        loop {
            if let Some(live) = &session.live {
                if session.state.waiting_on_model() && !live.reasking {
                    break;
                }
                match self.watch(session, &mut out).await? {
                    Watched::Waiting => break,
                    Watched::Stopped => continue,
                }
            }
            let reask =
                session.model_calls == ModelCaller::Harness && session.state.waiting_on_model();
            let state = &mut session.state;
            match &state.compaction {
                Some(Compaction::Requested) if reask => {
                    let items = state.history.clone();
                    self.start_thread(session, items, Start::Compact).await?;
                    session.live.as_mut().ok_or(())?.reasking = true;
                    continue;
                }
                Some(Compaction::Requested) => break,
                // A compaction whose thread is gone: a new thread compacts again with its result.
                Some(Compaction::Answered(_)) => {
                    let items = state.history.clone();
                    self.start_thread(session, items, Start::Compact).await?;
                    continue;
                }
                None => {}
            }
            if let Some(pending) = &state.pending {
                if session.redrive.is_none() && reask {
                    let items = pending.clone();
                    self.start_thread(session, items, Start::Turn(Vec::new()))
                        .await?;
                    session.live.as_mut().ok_or(())?.reasking = true;
                    continue;
                }
                if session.redrive.is_none() {
                    break;
                }
                let items = pending.clone();
                self.start_thread(session, items, Start::Turn(Vec::new()))
                    .await?;
                continue;
            }
            if !state.calls.is_empty() {
                if state.calls.iter().any(|call| call.output.is_none()) {
                    break;
                }
                state.close_calls();
                let items = state.history.clone();
                // Past the limit, Codex compacts the history before the turn's next request.
                let limit = self.upstream.compact_limit(&state.metadata.model);
                let start = if state.needs_compaction(limit) {
                    Start::Compact
                } else {
                    Start::Turn(std::mem::take(&mut state.queued))
                };
                self.start_thread(session, items, start).await?;
                continue;
            }
            if state.queued.is_empty() {
                if !state.in_turn {
                    // An interrupt cleared the messages it was read for; the next turn reads again.
                    state.metadata.turn_time = None;
                }
                break;
            }
            if !state.metadata.ready() {
                let pending = state.requests.values().map(|(request, _)| request);
                out.extend(state.metadata.turn_requests(pending));
                break;
            }
            if !state.in_turn {
                state.in_turn = true;
                out.push(LogEntry::Log {
                    event: Some(Event::TurnStarted),
                    native: None,
                });
                session.release_held(&self.upstream, &mut out)?;
            }
            let state = &mut session.state;
            state.history.append(&mut state.inbox);
            let items = state.history.clone();
            let input = std::mem::take(&mut state.queued);
            self.start_thread(session, items, Start::Turn(input))
                .await?;
        }

        if session.state.queued != queued_before {
            out.push(
                Native::Queue {
                    messages: session.state.queued.clone(),
                }
                .into_log(None),
            );
        }
        let sleeps = session
            .sleeps()
            .into_iter()
            .map(|(_, _, deadline)| deadline);
        let wake_at = sleeps.chain(session.state.cells.wake_at()).min();
        Ok(Advanced {
            entries: out,
            wake_at,
        })
    }

    fn native_call(&self, session: &Self::Session) -> Option<NativeCall> {
        let held = session.live.as_ref()?.parked.as_ref()?;
        Some(NativeCall {
            url: self.responses_url.clone(),
            headers: held.headers.clone(),
        })
    }

    async fn freeze(&self, mut session: Self::Session) -> Result<(), ()> {
        self.stop_thread(&mut session).await
    }

    /// A full fork copies the history through the thread's last finished turn, leaving out
    /// requests that turn abandoned without an answer. The open turn, which holds the spawn
    /// itself, isn't copied. A turn count can't be cut out of the log, because every model
    /// request's input holds the whole history before it. Code-mode cells aren't copied either:
    /// as in Codex, a new thread starts a new code-mode session, and the copied model requests
    /// already hold every `exec` output.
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
                        .filter(|row| match &row.entry {
                            LogEntry::Request { .. } => answered.contains(&row.id),
                            LogEntry::Log {
                                native: Some(native),
                                ..
                            } => !matches!(Native::deserialize(native), Ok(Native::Cell(_))),
                            _ => true,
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
            if let Some(turn_id) = turn_id {
                let _ = server
                    .call(
                        "turn/interrupt",
                        json!({ "threadId": thread_id, "turnId": turn_id }),
                    )
                    .await;
            }
            let _ = server
                .call("thread/unsubscribe", json!({ "threadId": thread_id }))
                .await;
        });
    }
}
