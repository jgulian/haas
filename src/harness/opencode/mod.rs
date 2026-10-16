//! The OpenCode implementation of [`Harness`]: one patched OpenCode server whose plugin
//! (`third_party/opencode/thread.ts`) sends model calls to the [`Gateway`] and defers every tool
//! call. The log keeps OpenCode's durable events, and `/sync/replay` rebuilds a session from them.
//! Uses `contract` and `gateway`.
//!
//! Children: `session` is a running session, `restore` rebuilds one from the log, `server` runs
//! the OpenCode process, `native` holds what the harness stores in a log row's `native` and the
//! view of OpenCode's events, `tools` maps OpenCode's built-in tools, and `task` maps `task` onto
//! subagent requests. Start at [`OpenCodeHarness`].
//!
//! A model request, end to end. The plugin's provider sends OpenCode's call to the gateway, signed
//! with its API key, and the session holds it while the log carries the request. Who answers it
//! is the thread's [`crate::database::ModelCaller`].
//!
//! ```mermaid
//! sequenceDiagram
//!     participant OC as OpenCode
//!     participant GW as Gateway
//!     participant H as OpenCode harness
//!     participant HM as Harness manager
//!     participant DB as Database
//!     participant WS as Workspace service
//!     participant API
//!     participant SDK
//!     participant UP as Upstream endpoint
//!     OC->>GW: POST /v1/responses, signed with the provider's API key, with X-HaaS-Session
//!     GW->>H: hold the call, keeping its headers
//!     H-->>HM: the step's events, then a model request with the call's body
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
//!             H->>OC: continue the replayed session
//!             OC->>GW: ask again, held without logging a second request
//!         end
//!         HM->>DB: poll until the request is pending
//!         HM->>H: native_call, the held call's URL and headers
//!         HM->>UP: POST the logged body with those headers, less X-HaaS-Session
//!         UP-->>HM: the server-sent events
//!         HM->>DB: append the events as the response row
//!     end
//!     HM->>DB: read the response row
//!     HM->>H: advance with it
//!     H->>GW: answer the held call
//!     GW-->>OC: stream the events
//! ```
//!
//! # Properties
//! - After a rollback deletes a tool result and everything after it, a session reopened from
//!   the shortened log, even on the same server, continues from the replacement result and keeps
//!   nothing that was deleted.
//!   ([`src/harness/opencode/tests.rs::real_opencode_reopens_after_a_rollback`](https://github.com/jgulian/haas/blob/main/src/harness/opencode/tests.rs))

mod native;
mod restore;
mod server;
mod session;
mod task;
#[cfg(test)]
mod tests;
mod tools;

use std::{path::PathBuf, sync::Arc};

use async_trait::async_trait;
use reqwest::{Client, Method, StatusCode};
use serde_json::{Value, json};
use tokio::sync::OnceCell;
use tracing::instrument;

use self::{
    native::Native,
    restore::{Restored, replay_event},
    server::Server,
    session::OpenCodeSession,
    task::Agents,
    tools::{CallOutcome, Plan},
};
use super::{
    Metadata, TurnOutcome,
    contract::{
        Advanced, Harness, LogEntry, LogRow, NativeCall, Request, Response, ThreadConfiguration,
        ToolResult,
    },
    event::Event,
    gateway::{Gateway, ModelCall},
    image::Image,
};
use crate::{
    database::ModelCaller,
    file_store::FileStore,
    timing::{OPENCODE_CONNECT_TIMEOUT, unix_millis},
    tools::{
        AgentInput, AgentRequest, AgentResponse, CommandResult, FileError, Fork, ToolCall,
        WorkspaceRequest, WorkspaceResult, WorkspaceTool,
    },
};

/// The header the plugin sets on model calls, naming the OpenCode session.
const SESSION_HEADER: &str = "x-haas-session";
/// The provider the OpenCode configuration points at the gateway.
const PROVIDER: &str = "haas";
/// The provider's one configured model; threads use their own model names with its settings.
const TEMPLATE_MODEL: &str = "default";

pub(crate) struct OpenCodeHarnessConfig {
    pub(crate) binary: PathBuf,
    /// The bundled thread plugin, `target/opencode/thread.js` after `bun run build`.
    pub(crate) plugin: PathBuf,
    /// The context and output limits OpenCode assumes for every model; each thread's model name
    /// comes from its configuration.
    pub(crate) context_limit: u64,
    pub(crate) output_limit: u64,
    /// Where the workspace copies the images `read` attaches, and their prepared copies go.
    pub(crate) file_store: Arc<dyn FileStore>,
    /// The API key OpenCode's provider signs the model calls threads make themselves with.
    pub(crate) api_key: Option<String>,
    /// The base URL OpenCode's provider would send those calls to.
    pub(crate) model_url: String,
}

pub(crate) struct OpenCodeHarness {
    // Dropped first, so OpenCode stops before the gateway it calls.
    server: Server,
    gateway: Gateway,
    /// The Responses API endpoint of the model calls threads make themselves.
    responses_url: String,
    client: Client,
    file_store: Arc<dyn FileStore>,
    /// OpenCode's agents, read from the server the first time a `task` call or a child's
    /// session needs them.
    agents: OnceCell<Agents>,
}

enum Next {
    Call(Option<ModelCall>),
    Done(Result<Result<(), ()>, tokio::task::JoinError>),
}

impl OpenCodeHarness {
    pub(crate) async fn start(config: OpenCodeHarnessConfig) -> Result<Self, ()> {
        let gateway = Gateway::start(SESSION_HEADER).await?;
        let server = Server::start(&config, gateway.base_url()).await?;
        let client = Client::builder()
            .no_proxy()
            .connect_timeout(OPENCODE_CONNECT_TIMEOUT)
            .build()
            .map_err(|error| tracing::error!("Build the OpenCode client: {error}"))?;

        Ok(Self {
            server,
            gateway,
            responses_url: format!("{}/responses", config.model_url),
            client,
            file_store: config.file_store,
            agents: OnceCell::new(),
        })
    }

    async fn agents(&self) -> Result<&Agents, ()> {
        self.agents
            .get_or_try_init(|| async {
                Agents::read(&self.call(Method::GET, "/agent", None).await?)
            })
            .await
    }

    #[instrument(skip_all)]
    async fn call(&self, method: Method, path: &str, body: Option<Value>) -> Result<Value, ()> {
        let mut request = self
            .client
            .request(method.clone(), format!("{}{path}", self.server.url));
        if let Some(body) = body {
            request = request.json(&body);
        }
        let response = request
            .send()
            .await
            .map_err(|error| tracing::error!("OpenCode {method} {path}: {error}"))?;
        let status = response.status();
        let text = response.text().await.unwrap_or_default();
        if !status.is_success() {
            tracing::error!("OpenCode {method} {path} returned {status}: {text}");
            return Err(());
        }
        if text.is_empty() {
            return Ok(Value::Null);
        }
        serde_json::from_str(&text).map_err(|error| {
            tracing::error!("OpenCode {method} {path} returned invalid JSON: {error}")
        })
    }

    /// Stop any loop and remove the session, whether or not this server knows it.
    async fn discard(&self, id: &str) -> Result<(), ()> {
        for method in [Method::POST, Method::DELETE] {
            let path = if method == Method::POST {
                format!("/session/{id}/abort")
            } else {
                format!("/session/{id}")
            };
            let response = self
                .client
                .request(method.clone(), format!("{}{path}", self.server.url))
                .send()
                .await
                .map_err(|error| tracing::error!("OpenCode {method} {path}: {error}"))?;
            let status = response.status();
            if !status.is_success() && status != StatusCode::NOT_FOUND {
                tracing::error!("OpenCode {method} {path} returned {status}");
                return Err(());
            }
        }
        Ok(())
    }

    /// The durable events after the last flushed one, in sequence order.
    async fn history(&self, session: &OpenCodeSession) -> Result<Vec<Value>, ()> {
        let mut known = serde_json::Map::new();
        if let Some(seq) = session.flushed {
            known.insert(session.id.clone(), json!(seq));
        }
        let known = Value::Object(known);
        let events = self
            .call(Method::POST, "/sync/history", Some(known))
            .await?;
        let mut events: Vec<Value> = serde_json::from_value(events)
            .map_err(|error| tracing::error!("Invalid OpenCode history: {error}"))?;
        // The route returns every other aggregate's whole history as well.
        events.retain(|event| event["aggregate_id"] == session.id.as_str());
        Ok(events)
    }

    fn start_driver(&self, session: &mut OpenCodeSession) {
        let client = self.client.clone();
        let url = format!("{}/session/{}/continue", self.server.url, session.id);
        session.driver = Some(tokio::spawn(async move {
            let response = client
                .post(&url)
                .send()
                .await
                .map_err(|error| tracing::error!("Continue OpenCode session: {error}"))?;
            let status = response.status();
            if !status.is_success() {
                let text = response.text().await.unwrap_or_default();
                tracing::error!("Continue OpenCode session returned {status}: {text}");
                return Err(());
            }
            Ok(())
        }));
    }

    /// Send the queued user messages, unless they must wait for the workspace's answers to the
    /// turn's requests or a re-driven step. A turn they start first gives the thread plugin its
    /// environment, dated by the turn's time.
    async fn send_queued(
        &self,
        session: &mut OpenCodeSession,
        out: &mut Vec<LogEntry>,
    ) -> Result<(), ()> {
        if !session.metadata.ready() || session.redrive.is_some() || session.reasking {
            return Ok(());
        }
        for text in std::mem::take(&mut session.queued) {
            if !session.in_turn {
                session.in_turn = true;
                out.push(LogEntry::Log {
                    event: Some(Event::TurnStarted),
                    native: None,
                });
                let body = json!({ "metadata": session.thread_metadata() });
                let path = format!("/session/{}", session.id);
                self.call(Method::PATCH, &path, Some(body)).await?;
            }
            self.send(session, text).await?;
        }
        Ok(())
    }

    async fn send(&self, session: &mut OpenCodeSession, text: String) -> Result<(), ()> {
        let model = &session.metadata.model;
        let mut body = json!({
            "parts": [{ "type": "text", "text": text }],
            "model": { "providerID": PROVIDER, "modelID": model },
            "noReply": true,
        });
        if let Some(system) = &session.system_prompt {
            body["system"] = json!(system);
        }
        if let Some(agent) = &session.metadata.agent {
            body["agent"] = json!(agent);
        }
        let path = format!("/session/{}/message", session.id);
        self.call(Method::POST, &path, Some(body)).await?;
        if session.driver.is_some() {
            session.steered = true;
        }
        Ok(())
    }

    /// Format a translated call's workspace result into OpenCode's output and complete the call.
    async fn finish(
        &self,
        session: &OpenCodeSession,
        call_id: &str,
        result: Result<CommandResult, String>,
    ) -> Result<(), ()> {
        let part = session.view.tool(call_id).ok_or(())?;
        let tool = part["tool"].as_str().unwrap_or_default();
        let context = session.contexts.get(call_id).unwrap_or(&Value::Null);
        let place = session.place()?;
        let outcome = tools::finish(tool, &part["state"]["input"], context, result, &place);
        self.complete(session, call_id, outcome).await
    }

    /// Fail an image read the workspace refused, as OpenCode's `read` fails it.
    ///
    /// # Errors
    /// Fails when OpenCode refuses the part.
    async fn refuse_image(
        &self,
        session: &OpenCodeSession,
        call_id: &str,
        refused: FileError,
    ) -> Result<(), ()> {
        let part = session.view.tool(call_id).ok_or(())?;
        let outcome = tools::refuse_image(&part["state"]["input"], refused, &session.place()?);
        self.complete(session, call_id, outcome).await
    }

    /// Attach the image an image read copied into the file store at `key`, and complete the call.
    ///
    /// # Errors
    /// Fails when the file store can't give the image back, or OpenCode refuses the part.
    async fn finish_image(
        &self,
        session: &OpenCodeSession,
        call_id: &str,
        key: &str,
    ) -> Result<(), ()> {
        let part = session.view.tool(call_id).ok_or(())?;
        let image = Image::read(&*self.file_store, key, tools::IMAGE_MODE).await?;
        let outcome = tools::finish_image(&part["state"]["input"], image, &session.place()?);
        self.complete(session, call_id, outcome).await
    }

    /// Write a deferred call's outcome into its part, exactly as OpenCode's processor would.
    async fn complete(
        &self,
        session: &OpenCodeSession,
        call_id: &str,
        outcome: CallOutcome,
    ) -> Result<(), ()> {
        let Some(part) = session.view.tool(call_id) else {
            tracing::error!("OpenCode session has no part for call {call_id}");
            return Err(());
        };
        let mut part = part.clone();
        let state = &part["state"];
        let time = json!({ "start": state["time"]["start"], "end": unix_millis() });
        part["state"] = match outcome {
            CallOutcome::Completed {
                output,
                title,
                metadata,
                attachment,
            } => {
                let mut completed = json!({
                    "status": "completed",
                    "input": state["input"],
                    "output": output,
                    "title": title,
                    "metadata": metadata,
                    "time": time,
                });
                if let Some(image) = attachment {
                    // OpenCode gives each attachment its own part ID.
                    let id = format!("prt_{}", uuid::Uuid::new_v4().simple());
                    completed["attachments"] = json!([{
                        "id": id,
                        "sessionID": session.id,
                        "messageID": part["messageID"],
                        "type": "file",
                        "mime": image.mime,
                        "url": image.url,
                    }]);
                }
                completed
            }
            // As `failToolCall`, which keeps the metadata the call had while running.
            CallOutcome::Failed(error) => json!({
                "status": "error",
                "input": state["input"],
                "error": error,
                "metadata": state["metadata"],
                "time": time,
            }),
            // As the processor's cleanup after an abort.
            CallOutcome::Aborted => {
                let mut metadata = state["metadata"].clone();
                if !metadata.is_object() {
                    metadata = json!({});
                }
                metadata["interrupted"] = json!(true);
                let mut aborted = state.clone();
                aborted["status"] = json!("error");
                aborted["error"] = json!("Tool execution aborted");
                aborted["metadata"] = metadata;
                aborted["time"] = time;
                aborted
            }
        };
        let path = format!(
            "/session/{}/message/{}/part/{}",
            session.id,
            part["messageID"].as_str().unwrap_or_default(),
            part["id"].as_str().unwrap_or_default(),
        );
        self.call(Method::PATCH, &path, Some(part)).await?;
        Ok(())
    }

    async fn interrupt(
        &self,
        session: &mut OpenCodeSession,
        out: &mut Vec<LogEntry>,
    ) -> Result<(), ()> {
        session.queued.clear();
        if !session.in_turn {
            return Ok(());
        }
        if let Some(driver) = session.driver.take() {
            self.call(
                Method::POST,
                &format!("/session/{}/abort", session.id),
                None,
            )
            .await?;
            // The loop has ended either way; its outcome is in the events.
            let _ = driver.await;
        }
        session.parked = None;
        session.redrive = None;
        // Aborting a `task` call cancels its child, as OpenCode's abort does.
        for (request, native) in session.requests.values() {
            if let Request::Agent(AgentRequest::Wait { threads, .. }) = request
                && native.is_string()
            {
                for &thread in threads {
                    let request = AgentRequest::Interact {
                        thread,
                        input: AgentInput::Interrupt,
                    };
                    out.push(LogEntry::Request {
                        request: Request::Agent(request),
                        native: Value::Null,
                    });
                }
            }
        }
        // In the order the model made the calls, as OpenCode aborts them.
        let open = std::mem::take(&mut session.requested);
        for call_id in session
            .view
            .deferred()
            .into_iter()
            .filter(|id| open.contains(id))
        {
            self.complete(session, &call_id, CallOutcome::Aborted)
                .await?;
        }
        session.requests.retain(|_, (request, _)| {
            matches!(
                request,
                Request::Workspace(WorkspaceRequest {
                    tool: WorkspaceTool::Metadata,
                    ..
                })
            )
        });
        self.flush(session, out, false).await?;
        session.finish_turn(out, TurnOutcome::Interrupted { reason: None });
        Ok(())
    }

    /// Log the durable events OpenCode wrote since the last flush. With `hold_step`, the events of
    /// the step whose model call is outstanding stay unlogged until that step finishes.
    async fn flush(
        &self,
        session: &mut OpenCodeSession,
        out: &mut Vec<LogEntry>,
        hold_step: bool,
    ) -> Result<(), ()> {
        let events = self.history(session).await?;
        let end = if hold_step {
            session.view.step_start(&events)
        } else {
            events.len()
        };
        for event in events.into_iter().take(end) {
            let seq = event["seq"].as_u64();
            let mut projected = session.view.apply(&event).into_iter();
            session.flushed = seq.or(session.flushed);
            out.push(LogEntry::Log {
                event: projected.next(),
                native: Some(Native::Event(event).into_value()),
            });
            out.extend(projected.map(|event| LogEntry::Log {
                event: Some(event),
                native: None,
            }));
        }
        Ok(())
    }

    /// Run OpenCode until it needs something from outside, then log what it did.
    async fn settle(
        &self,
        session: &mut OpenCodeSession,
        out: &mut Vec<LogEntry>,
    ) -> Result<(), ()> {
        while session.driver.is_some() {
            if session.waiting_on_model() && !session.reasking {
                // The loop is blocked on a held model call; its step is not logged yet.
                return Ok(());
            }
            let next = {
                let driver = session.driver.as_mut().expect("driver is running");
                tokio::select! {
                    call = session.calls.next() => Next::Call(call),
                    done = driver => Next::Done(done),
                }
            };
            match next {
                Next::Call(None) => {
                    tracing::error!("The model gateway stopped");
                    return Err(());
                }
                Next::Call(Some(call)) => {
                    if let Some(result) = session.redrive.take() {
                        // The frozen step's model call, asked again after a replay. Messages
                        // held back so that it matches the logged request go out now.
                        call.held.answer(result);
                        self.send_queued(session, out).await?;
                        continue;
                    }
                    if std::mem::take(&mut session.reasking) {
                        // The logged request's call, asked again after a replay, which the
                        // harness sends itself once it may.
                        session.parked = Some(call.held);
                        self.send_queued(session, out).await?;
                        return Ok(());
                    }
                    self.flush(session, out, true).await?;
                    session.parked = Some(call.held);
                    let request = Request::Model { body: call.body };
                    out.push(LogEntry::Request {
                        request,
                        native: Value::Null,
                    });
                    return Ok(());
                }
                Next::Done(done) => {
                    session.driver = None;
                    done.map_err(|error| tracing::error!("OpenCode driver failed: {error}"))??;
                    if std::mem::take(&mut session.steered) {
                        // A message sent while the loop was ending would otherwise wait.
                        self.start_driver(session);
                    }
                }
            }
        }

        self.flush(session, out, false).await?;
        let mut answered = false;
        for call_id in session.view.deferred() {
            if session.requested.contains(&call_id) {
                continue;
            }
            let part = session.view.tool(&call_id).ok_or(())?.clone();
            let tool = part["tool"].as_str().unwrap_or_default();
            let input = &part["state"]["input"];
            let plan = if tool == "task" {
                let agents = self.agents().await?;
                Some(task::plan(input, session.depth, agents, &session.children))
            } else {
                tools::plan(tool, &call_id, input, &session.place()?)
            };
            let (request, context) = match plan {
                Some(Plan::Done(outcome)) => {
                    // Answered here, like a tool that fails before doing anything.
                    self.complete(session, &call_id, outcome).await?;
                    answered = true;
                    continue;
                }
                Some(Plan::Workspace { request, context }) => (
                    Request::Workspace(WorkspaceRequest {
                        tool: request,
                        checkpoint: false,
                    }),
                    context,
                ),
                Some(Plan::Agent { request, context }) => (Request::Agent(request), context),
                Some(Plan::Client) => {
                    let call = ToolCall {
                        name: tool.to_owned(),
                        arguments: input.clone(),
                    };
                    (Request::Client(call), Value::Null)
                }
                None => (session.thread_tool_request(tool, input)?, Value::Null),
            };
            let marker = Native::Call {
                call_id: call_id.clone(),
                tool: tool.to_owned(),
                arguments: input.clone(),
                context: context.clone(),
            };
            session.requested.insert(call_id.clone());
            session.contexts.insert(call_id.clone(), context);
            out.push(LogEntry::Log {
                event: None,
                native: Some(marker.into_value()),
            });
            out.push(LogEntry::Request {
                request,
                native: json!(call_id),
            });
        }
        if answered && !session.waiting_on_calls() {
            // Every call of the step is answered: the loop goes on, as after any results.
            self.start_driver(session);
            return Box::pin(self.settle(session, out)).await;
        }
        if session.in_turn
            && !session.waiting_on_calls()
            && !session.waiting_on_model()
            && session.queued.is_empty()
        {
            let outcome = session.view.outcome(session.depth > 0);
            session.finish_turn(out, outcome);
        }
        Ok(())
    }
}

#[async_trait]
impl Harness for OpenCodeHarness {
    type Session = OpenCodeSession;

    #[instrument(skip_all)]
    async fn open(
        &self,
        thread: &ThreadConfiguration,
        history: &[LogRow],
    ) -> Result<Self::Session, ()> {
        let thread_tools = thread.tools.iter().map(|tool| tool.name.clone()).collect();
        let tools = thread
            .tools
            .iter()
            .map(|tool| {
                json!({
                    "name": tool.name,
                    "description": tool.description,
                    "parameters": tool.parameters,
                })
            })
            .collect();
        let restored = Restored::read(history)?;

        let id = match restored.events.first() {
            Some(first) => {
                let id = first["aggregate_id"].as_str().ok_or(())?.to_owned();
                // A session dropped after an error may still run here.
                self.discard(&id).await?;
                let directory = self.server.work();
                let events: Vec<Value> = restored
                    .events
                    .iter()
                    .map(|event| replay_event(event, &directory))
                    .collect();
                let body = json!({ "directory": directory, "events": events });
                self.call(Method::POST, "/sync/replay", Some(body)).await?;
                id
            }
            None => {
                let mut body = json!({
                    "title": "HaaS thread",
                    "metadata": { "haas_thread": { "tools": tools } },
                });
                if thread.depth > 0 {
                    // A child's session, as `task` creates one for its subagent.
                    let agent = thread
                        .agent
                        .as_deref()
                        .expect("an OpenCode child is spawned by `task`, with an agent type");
                    body["agent"] = json!(agent);
                    body["permission"] = self.agents().await?.session_permission(agent);
                }
                let created = self.call(Method::POST, "/session", Some(body)).await?;
                created["id"].as_str().ok_or(())?.to_owned()
            }
        };

        Ok(OpenCodeSession {
            calls: self.gateway.calls(&id),
            id,
            depth: thread.depth,
            children: restored.children,
            thread_tools,
            tools: Value::Array(tools),
            system_prompt: thread.system_prompt.clone(),
            model_calls: thread.model_calls,
            metadata: Metadata {
                model: thread.model.clone(),
                agent: thread.agent.clone(),
                reasoning_effort: thread.reasoning_effort.clone(),
                workspace: restored.metadata,
                turn_time: restored.turn_time,
            },
            flushed: restored
                .events
                .last()
                .and_then(|event| event["seq"].as_u64()),
            view: restored.view,
            requests: restored.requests,
            requested: restored.requested,
            contexts: restored.contexts,
            queued: restored.queued,
            in_turn: restored.in_turn,
            driver: None,
            steered: false,
            parked: None,
            reasking: false,
            redrive: restored.redrive,
        })
    }

    #[instrument(skip_all)]
    async fn advance(
        &self,
        session: &mut Self::Session,
        rows: Vec<LogRow>,
    ) -> Result<Advanced, ()> {
        let mut out = Vec::new();
        let waiting_on_calls = session.waiting_on_calls();
        let queued_before = session.queued.clone();
        let mut continue_loop = false;
        let mut interrupted = false;

        for row in rows {
            let (response, responds_to) = match row.entry {
                LogEntry::Request { request, native } => {
                    session.requests.insert(row.id, (request, native));
                    continue;
                }
                LogEntry::Response {
                    response,
                    responds_to,
                } => (response, responds_to),
                // The session's own output, already applied.
                LogEntry::Log { .. } | LogEntry::Rollback { .. } => continue,
            };
            let target = responds_to.and_then(|id| session.requests.remove(&id));
            // A call's request holds its call ID as `native`.
            let call_id = target
                .as_ref()
                .and_then(|(_, native)| native.as_str().map(str::to_owned));
            if let Some(call_id) = &call_id {
                session.requested.remove(call_id);
            }
            match response {
                Response::Interrupt { .. } => {
                    self.interrupt(session, &mut out).await?;
                    interrupted = true;
                    continue_loop = false;
                }
                Response::UserMessage { text, .. } => session.queued.push(text),
                Response::Model { events } if target.is_some() => match session.parked.take() {
                    Some(held) => held.answer(events),
                    None => {
                        session.redrive = Some(events);
                        continue_loop = true;
                    }
                },
                Response::Client(result) => {
                    if let Some(call_id) = &call_id {
                        let outcome = match result {
                            ToolResult::Output(output) => CallOutcome::Completed {
                                output,
                                title: String::new(),
                                metadata: json!({}),
                                attachment: None,
                            },
                            ToolResult::Error(error) => CallOutcome::Failed(error),
                        };
                        self.complete(session, call_id, outcome).await?;
                    }
                }
                Response::Workspace {
                    result: WorkspaceResult::Metadata(metadata),
                    ..
                } => {
                    // Otherwise a late answer to a request an interrupt abandoned.
                    if target.is_some() {
                        session.metadata.workspace = Some(metadata);
                    }
                }
                Response::Workspace {
                    result: WorkspaceResult::Clock(time),
                    ..
                } => {
                    if target.is_some() {
                        session.metadata.turn_time = Some(time);
                    }
                }
                Response::Workspace {
                    result: WorkspaceResult::Command(result),
                    ..
                } => {
                    if let Some(call_id) = &call_id {
                        self.finish(session, call_id, Ok(result)).await?;
                    }
                }
                Response::Workspace {
                    result: WorkspaceResult::Checkpoint,
                    ..
                } => {
                    panic!("The harness manager never shows a harness a checkpoint result")
                }
                // Only an image read reads a file.
                Response::Workspace {
                    result: WorkspaceResult::File { key, .. },
                    ..
                } => {
                    if let Some(call_id) = &call_id {
                        self.finish_image(session, call_id, &key).await?;
                    }
                }
                Response::Workspace {
                    result: WorkspaceResult::Written,
                    ..
                } => {
                    panic!("Only a client asks to write a file, and a harness never sees it")
                }
                Response::Workspace {
                    result: WorkspaceResult::Error(error),
                    ..
                } => {
                    if let Some(call_id) = &call_id {
                        self.finish(session, call_id, Err(error)).await?;
                    }
                }
                // Only an image read reads a file.
                Response::Workspace {
                    result: WorkspaceResult::FileError(refused),
                    ..
                } => {
                    if let Some(call_id) = &call_id {
                        self.refuse_image(session, call_id, refused).await?;
                    }
                }
                // A message from another thread in the tree reaches OpenCode as a user message.
                Response::Agent(AgentResponse::Message { text, .. }) => session.queued.push(text),
                // A `task` call started its child, or resumed it: it waits for it next.
                Response::Agent(AgentResponse::Spawned { thread: child }) => {
                    session.children.insert(child);
                    if let Some(call_id) = call_id {
                        session.requested.insert(call_id.clone());
                        out.push(LogEntry::Request {
                            request: task::wait(child),
                            native: json!(call_id),
                        });
                    }
                }
                Response::Agent(AgentResponse::Interacted { .. }) => {
                    if let (
                        Some(call_id),
                        Some((
                            Request::Agent(AgentRequest::Interact {
                                thread: child,
                                input: AgentInput::Message { .. },
                            }),
                            _,
                        )),
                    ) = (call_id, &target)
                    {
                        session.requested.insert(call_id.clone());
                        out.push(LogEntry::Request {
                            request: task::wait(*child),
                            native: json!(call_id),
                        });
                    }
                }
                Response::Agent(AgentResponse::Waited { mut updates, .. }) => {
                    if let Some(call_id) = &call_id {
                        let update = updates
                            .pop()
                            .expect("a wait without a timeout has an update");
                        let context = session.contexts.get(call_id).unwrap_or(&Value::Null);
                        let outcome = task::finish(update.thread, update.status, context);
                        self.complete(session, call_id, outcome).await?;
                    }
                }
                // OpenCode has no notice of a finished child outside background mode, and
                // never lists its children.
                Response::Agent(AgentResponse::Notify(_) | AgentResponse::Listed { .. }) => {}
                // A late answer to a request an interrupt abandoned.
                Response::Model { .. } => {}
            }
        }

        // Calls an interrupt failed are not answered; the loop stays stopped.
        if waiting_on_calls && !session.waiting_on_calls() && !interrupted {
            continue_loop = true;
        }
        if session.queued.is_empty() && !session.in_turn {
            // An interrupt cleared the messages it was read for; the next turn reads again.
            session.metadata.turn_time = None;
        }
        if !session.queued.is_empty() && !session.metadata.ready() {
            let pending = session.requests.values().map(|(request, _)| request);
            out.extend(session.metadata.turn_requests(pending));
        } else if !session.queued.is_empty() && session.redrive.is_none() {
            self.send_queued(session, &mut out).await?;
            // Messages sent while calls are open wait for them, like a step in progress.
            continue_loop |= !session.waiting_on_calls() && !session.waiting_on_model();
        }

        let lost_call = session.model_calls == ModelCaller::Harness
            && session.parked.is_none()
            && session.redrive.is_none()
            && session
                .requests
                .values()
                .any(|(request, _)| matches!(request, Request::Model { .. }));
        if lost_call && session.driver.is_none() {
            // The loop asks for the logged request again, so the harness can send it.
            session.reasking = true;
            continue_loop = true;
        }
        if continue_loop && session.driver.is_none() {
            self.start_driver(session);
        }
        self.settle(session, &mut out).await?;
        if session.queued != queued_before {
            out.push(LogEntry::Log {
                event: None,
                native: Some(
                    Native::Queue {
                        messages: session.queued.clone(),
                    }
                    .into_value(),
                ),
            });
        }
        // OpenCode runs nothing on a timer of its own.
        Ok(Advanced {
            entries: out,
            wake_at: None,
        })
    }

    fn native_call(&self, session: &Self::Session) -> Option<NativeCall> {
        let mut headers = session.parked.as_ref()?.headers.clone();
        // The thread plugin's routing header, which OpenCode itself never sends.
        headers.remove(SESSION_HEADER);
        Some(NativeCall {
            url: self.responses_url.clone(),
            headers,
        })
    }

    async fn freeze(&self, mut session: Self::Session) -> Result<(), ()> {
        session.parked = None;
        let result = self.discard(&session.id).await;
        if let Some(driver) = session.driver.take() {
            let _ = driver.await;
        }
        result
    }

    /// OpenCode can't fork: its log rows carry the session's own ID, and a child opened from
    /// copies would replace the parent's live session.
    fn fork(_history: &[LogRow], fork: Fork) -> Option<Vec<LogRow>> {
        match fork {
            Fork::None => Some(Vec::new()),
            Fork::All | Fork::Turns(_) => None,
        }
    }
}
