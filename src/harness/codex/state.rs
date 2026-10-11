//! A Codex session's state between threads: the model-visible history, the calls of the last
//! model result, the requests still open and the code-mode cells, all rebuilt from the log by
//! [`State::read`]. Uses `native` for the log's markers, `tools` to format answers, `code_mode`
//! for cells and `image` for the images `view_image` reads.

#[cfg(test)]
mod tests;

use std::{
    collections::{HashMap, HashSet},
    ops::Range,
};

use serde::Deserialize;
use serde_json::{Value, json};

use super::{
    code_mode::{Cells, Record, output_text},
    native::{Awaiting, Native},
    tools::{self, AgentStep, Agents},
};
use crate::{
    database::EventId,
    file_store::FileStore,
    harness::{
        Metadata,
        contract::{LogEntry, LogRow, Request, Response, ToolResult},
        event::Event,
        image::Image,
    },
    tools::{AgentResponse, WorkspaceRequest, WorkspaceResult, WorkspaceTool},
};

/// The user message Codex adds to the history when a turn is interrupted (codex-cli 0.159.0).
const TURN_ABORTED: &str = "<turn_aborted>\nThe user interrupted the previous turn on purpose. \
     Any running unified exec processes may still be running in the background. If any \
     tools/commands were aborted, they may have partially executed.\n</turn_aborted>";

/// Everything a session knows between Codex threads; the log alone rebuilds it.
#[derive(Default)]
pub(super) struct State {
    /// The model is set when the session opens; the log holds only the workspace's part.
    pub(super) metadata: Metadata,
    /// Model-visible items without Codex's initial context.
    pub(super) history: Vec<Value>,
    /// The input (without initial context) of the model request waiting for its result.
    pub(super) pending: Option<Vec<Value>>,
    /// The calls of the last model result, in order.
    pub(super) calls: Vec<Call>,
    /// Each request read back from the log, with its `native`, that has no result yet and was
    /// not abandoned when its turn ended.
    pub(super) requests: HashMap<EventId, (Request, Option<Awaiting>)>,
    pub(super) queued: Vec<String>,
    /// Items for the history before the next model request, such as subagent notifications.
    pub(super) inbox: Vec<Value>,
    pub(super) in_turn: bool,
    pub(super) agents: Agents,
    /// What formatting each translated call's answer needs, by call ID.
    pub(super) contexts: HashMap<String, Value>,
    pub(super) cells: Cells,
    /// `view_image` calls the workspace answered with a file-store key, by call ID, until
    /// [`State::read_images`] reads their images.
    images: Vec<(String, String)>,
    /// `ToolFinished` events for answers not logged yet. `read` drops them: the log has them.
    ended: Vec<Event>,
    /// The tokens the last model result counted (its `usage.total_tokens`), which Codex holds
    /// against the model's compaction limit.
    tokens: Option<i64>,
    /// A compaction of [`State::history`] requested and not yet followed by the next model
    /// request.
    pub(super) compaction: Option<Compaction>,
}

/// Where a compaction stands until the model request after it.
pub(super) enum Compaction {
    /// Its model request waits for a result.
    Requested,
    /// Its model request has this result, which a thread that compacts again is given.
    Answered(Vec<Value>),
}

pub(super) struct Call {
    pub(super) id: String,
    pub(super) name: String,
    /// The tool's namespace, such as `clock`.
    pub(super) namespace: Option<String>,
    /// A custom (freeform) tool call, such as `apply_patch`, rather than a function call.
    pub(super) custom: bool,
    /// The function call's JSON arguments, or the custom call's input, as the model sent them.
    pub(super) arguments: String,
    /// The call's output: text, or an `exec` or `wait` observation's content items.
    pub(super) output: Option<Value>,
    /// When the call was requested, in milliseconds since the Unix epoch.
    pub(super) requested_at: u64,
}

impl Call {
    /// The name the harness plans the call by (see [`tools::qualified`]).
    pub(super) fn tool(&self) -> String {
        tools::qualified(self.namespace.as_deref(), &self.name)
    }

    /// The call as the model made it: function arguments as JSON, or a custom call's input.
    pub(super) fn started(&self) -> Event {
        let parsed = if self.custom {
            None
        } else {
            serde_json::from_str(&self.arguments).ok()
        };
        let arguments = parsed.unwrap_or_else(|| Value::String(self.arguments.clone()));
        Event::ToolStarted {
            call_id: self.id.clone(),
            tool: self.tool(),
            arguments,
        }
    }
}

impl State {
    /// Rebuild a session's state from its log. `name` is the name the thread's parent gave it,
    /// which names a multi-agent v2 child's agent path. Only the images of `view_image` calls
    /// still open are read from `store`: an answered call's image is in the model request that
    /// followed it.
    ///
    /// # Errors
    /// Fails when the log holds a payload the harness didn't write, the file store can't give back
    /// an open call's image, or a code-mode cell fails to replay.
    pub(super) async fn read(
        history: &[LogRow],
        name: Option<&str>,
        store: &dyn FileStore,
    ) -> Result<Self, ()> {
        let mut state = Self::default();
        state.agents.set_path(name);
        let mut initial_context = 0;
        let mut compacted = 0;
        let mut compacting = false;
        for row in history {
            match &row.entry {
                LogEntry::Log { event, native } => {
                    match event {
                        Some(Event::TurnStarted) => state.in_turn = true,
                        Some(Event::TurnFinished { .. }) => state.end_turn(),
                        _ => {}
                    }
                    let Some(native) = native else {
                        continue;
                    };
                    let native = Native::deserialize(native).map_err(|error| {
                        tracing::error!("Invalid Codex native payload: {error}")
                    })?;
                    match native {
                        Native::Model {
                            initial_context: count,
                            compacted: before,
                        } => {
                            (initial_context, compacted, compacting) = (count, before, false);
                        }
                        Native::Compact {
                            initial_context: count,
                        } => (initial_context, compacted, compacting) = (count, 0, true),
                        Native::Call {
                            call_id,
                            context,
                            at,
                            ..
                        } => {
                            if let Some(call) = state.calls.iter_mut().find(|c| c.id == call_id) {
                                call.requested_at = at;
                            }
                            state.contexts.insert(call_id, context);
                        }
                        Native::Answered { call_id, output } => {
                            state.answer(&call_id, output, false);
                        }
                        Native::Aborted { items } => state.history.extend(items),
                        Native::Queue { messages } => state.queued = messages,
                        Native::Item(_) => {}
                        Native::Cell(record) => {
                            match &record {
                                Record::Observed {
                                    call_id, output, ..
                                } => state.set_output(call_id, output.clone()),
                                Record::Notified { item } => state.inbox.push(item.clone()),
                                _ => {}
                            }
                            state.cells.read(record);
                        }
                    }
                }
                LogEntry::Request { request, native } => {
                    if let Request::Model { body } = request {
                        let input = body["input"].as_array().ok_or(())?;
                        if compacting {
                            // The initial context, the history, then Codex's compaction prompt.
                            let end = input.len().checked_sub(1).ok_or(())?;
                            state.history = input.get(initial_context..end).ok_or(())?.to_vec();
                            state.compaction = Some(Compaction::Requested);
                        } else {
                            let context = compacted..compacted + initial_context;
                            state.pending = Some(without(input, context).ok_or(())?);
                            state.compaction = None;
                        }
                        // The request's input already holds the last step's calls and outputs,
                        // and everything injected before it.
                        state.calls.clear();
                        state.inbox.clear();
                    }
                    state
                        .requests
                        .insert(row.id, (request.clone(), Awaiting::read(native)));
                }
                // The deleted rows are already gone from the history.
                LogEntry::Rollback { .. } => {}
                LogEntry::Response {
                    response,
                    responds_to,
                } => {
                    let target = responds_to.and_then(|id| state.requests.remove(&id));
                    match (response.clone(), target) {
                        (Response::Model { events }, Some(_)) if state.compaction.is_some() => {
                            state.compaction = Some(Compaction::Answered(events));
                        }
                        (Response::Model { events }, Some(_)) => state.deliver(&events),
                        (
                            Response::Workspace {
                                result: WorkspaceResult::Metadata(metadata),
                                ..
                            },
                            Some(_),
                        ) => {
                            state.metadata.workspace = Some(metadata);
                        }
                        // A script's clock call has a `native`; the turn's own has none.
                        (
                            Response::Workspace {
                                result: WorkspaceResult::Clock(time),
                                ..
                            },
                            Some((_, None)),
                        ) => {
                            state.metadata.turn_time = Some(time);
                        }
                        // Queued messages come back with the queue marker that follows.
                        (
                            Response::Agent(AgentResponse::Message {
                                text,
                                start_turn: false,
                                ..
                            }),
                            None,
                        ) => state.inbox.push(tools::user_message(&text)),
                        (Response::Agent(AgentResponse::Message { .. }), None) => {}
                        // A further request for the call is in the log with its own marker.
                        (Response::Agent(response), target) => {
                            state.agent_answer(target, response);
                        }
                        (response, Some(request)) => state.respond(request, response),
                        _ => {}
                    }
                }
            }
        }
        state.read_images(store).await?;
        state.ended.clear();
        let open: HashSet<String> = state
            .calls
            .iter()
            .filter(|call| call.output.is_none())
            .map(|call| call.id.clone())
            .collect();
        state.cells.replay(&open).await?;
        Ok(state)
    }

    /// A model request with the date in Codex's environment context, the input items in
    /// `initial_context`, taken from the turn's time: Codex writes this host's local date and
    /// timezone there, which the model must not see. The time is UTC, so the timezone becomes
    /// `Etc/UTC`.
    pub(super) fn dated(&self, mut body: Value, initial_context: Range<usize>) -> Value {
        let time = self
            .metadata
            .turn_time
            .expect("a model request runs in a turn, which starts only once it has its time");
        // As Codex formats `current_date`.
        let date = time.format("%Y-%m-%d").to_string();
        let items = body["input"].as_array_mut().into_iter().flatten();
        let items = items
            .skip(initial_context.start)
            .take(initial_context.len());
        for item in items {
            let parts = item["content"].as_array_mut().into_iter().flatten();
            for part in parts {
                let Some(text) = part["text"].as_str() else {
                    continue;
                };
                let text = replace_element(text, "current_date", &date);
                part["text"] = json!(replace_element(&text, "timezone", "Etc/UTC"));
            }
        }
        body
    }

    /// Whether the last model result counted at least `limit` tokens, past which Codex compacts
    /// the history before its next model request.
    pub(super) fn needs_compaction(&self, limit: Option<i64>) -> bool {
        matches!((self.tokens, limit), (Some(tokens), Some(limit)) if tokens >= limit)
    }

    pub(super) fn waiting_on_model(&self) -> bool {
        self.requests
            .values()
            .any(|(request, _)| matches!(request, Request::Model { .. }))
    }

    /// The answer to a translated call, or a user's reply to open questions. `request` is the
    /// answered request with whoever waits on it.
    pub(super) fn respond(
        &mut self,
        (request, awaiting): (Request, Option<Awaiting>),
        response: Response,
    ) {
        let Some(Awaiting::Call(call_id)) = awaiting else {
            return;
        };
        let call_id = call_id.as_str();
        let question =
            matches!(&request, Request::Client(call) if call.name == tools::ASYNC_QUESTION);
        match response {
            // The client's answer to an async question reaches the model as the user's reply.
            Response::Client(ToolResult::Output(reply)) if question => self.queued.push(reply),
            Response::Client(_) if question => {}
            // A function call's output is text either way.
            Response::Client(result) => {
                let (output, is_error) = match result {
                    ToolResult::Output(output) => (output, false),
                    ToolResult::Error(error) => (error, true),
                };
                self.answer(call_id, output, is_error);
            }
            Response::Workspace { result, .. } => {
                let Some(name) = self.call_name(call_id) else {
                    return;
                };
                let result = match result {
                    WorkspaceResult::Command(result) => Ok(result),
                    WorkspaceResult::Error(error) => Err(error),
                    // A metadata result answers its own request, not a call.
                    WorkspaceResult::Metadata(_) => return,
                    WorkspaceResult::Clock(_) => {
                        panic!("Codex asks the clock for a turn or a script, never for a call")
                    }
                    WorkspaceResult::Checkpoint => {
                        panic!("The harness manager never shows a harness a checkpoint result")
                    }
                    // Only `view_image` reads a file; its image is read from the file store later.
                    WorkspaceResult::File { key, size } => {
                        let context = self.contexts.get(call_id).unwrap_or(&Value::Null);
                        match tools::oversized_image(context, size) {
                            Some(error) => self.answer(call_id, error, true),
                            None => self.images.push((call_id.to_owned(), key)),
                        }
                        return;
                    }
                    WorkspaceResult::FileError(refused) => {
                        let context = self.contexts.get(call_id).unwrap_or(&Value::Null);
                        let output = tools::refused_image(context, refused);
                        self.answer(call_id, output, true);
                        return;
                    }
                    WorkspaceResult::Written => {
                        panic!("Only a client asks to write a file, and a harness never sees it")
                    }
                };
                let is_error = result.is_err();
                let context = self.contexts.get(call_id).unwrap_or(&Value::Null);
                let output = tools::finish_workspace(&name, context, result);
                self.answer(call_id, output, is_error);
            }
            _ => {}
        }
    }

    /// Answer each `view_image` call the workspace answered with its image, read from `store`.
    /// A call no longer open, such as one an interrupt aborted, is skipped.
    ///
    /// # Errors
    /// Fails when the file store can't give an image back.
    pub(super) async fn read_images(&mut self, store: &dyn FileStore) -> Result<(), ()> {
        for (call_id, key) in std::mem::take(&mut self.images) {
            let open = self
                .calls
                .iter()
                .any(|call| call.id == call_id && call.output.is_none());
            if !open {
                continue;
            }
            let context = self.contexts.get(&call_id).cloned().unwrap_or(Value::Null);
            let image = Image::read(store, &key, tools::image_mode(&context)).await?;
            match tools::view_image_output(&context, image) {
                Ok(items) => {
                    let url = items[0]["image_url"].as_str().unwrap_or_default();
                    // Codex's `log_output` for the call.
                    let text = format!("<image data URL omitted: {} bytes>", url.len());
                    self.finish_call(&call_id, items, text, false);
                }
                Err(error) => self.answer(&call_id, error, true),
            }
        }
        Ok(())
    }

    /// An agent response: the answer to a call, or a notice from a child. Returns the call's next
    /// request when it needs one, as `send_input` with `interrupt` does.
    pub(super) fn agent_answer(
        &mut self,
        target: Option<(Request, Option<Awaiting>)>,
        response: AgentResponse,
    ) -> Option<(String, AgentStep)> {
        let call_id = match target {
            Some((_, Some(Awaiting::Call(call_id)))) => Some(call_id),
            _ => None,
        };
        let Some(call_id) = call_id else {
            if let AgentResponse::Notify(state) = &response
                && let Some(notice) = self.agents.notice(state)
            {
                self.inbox.push(notice);
            }
            return None;
        };
        let name = self.call_name(&call_id)?;
        let context = self.contexts.get(&call_id).cloned().unwrap_or(Value::Null);
        self.agents.record(&name, &context, &response);
        match tools::finish_agent(&name, &context, response) {
            AgentStep::Output(output) => {
                self.answer(&call_id, output, false);
                None
            }
            next => Some((call_id, next)),
        }
    }

    /// Log and request a call's next agent request.
    pub(super) fn request_next(&mut self, call_id: String, next: AgentStep) -> Vec<LogEntry> {
        let AgentStep::Next { request, context } = next else {
            return Vec::new();
        };
        let Some(call) = self.calls.iter().find(|call| call.id == call_id) else {
            return Vec::new();
        };
        let marker = Native::Call {
            call_id: call_id.clone(),
            tool: call.name.clone(),
            arguments: Value::String(call.arguments.clone()),
            context: context.clone(),
            at: call.requested_at,
        };
        self.contexts.insert(call_id.clone(), context);
        let request = Request::Agent(request);
        vec![
            marker.into_log(None),
            LogEntry::Request {
                request,
                native: json!(call_id),
            },
        ]
    }

    /// The name a call is planned by (see [`Call::tool`]).
    fn call_name(&self, call_id: &str) -> Option<String> {
        self.calls
            .iter()
            .find(|call| call.id == call_id)
            .map(Call::tool)
    }

    /// The pending request's result arrived: it and its output become history.
    pub(super) fn deliver(&mut self, events: &[Value]) {
        self.tokens = events
            .iter()
            .find(|event| event["type"] == "response.completed")
            .and_then(|event| event["response"]["usage"]["total_tokens"].as_i64());
        let output = output_items(events);
        self.calls = output
            .iter()
            .filter_map(|item| {
                let (custom, arguments) = match item["type"].as_str()? {
                    "function_call" => (false, item["arguments"].as_str()?),
                    "custom_tool_call" => (true, item["input"].as_str()?),
                    _ => return None,
                };
                Some(Call {
                    id: item["call_id"].as_str()?.to_owned(),
                    name: item["name"].as_str()?.to_owned(),
                    namespace: item["namespace"].as_str().map(str::to_owned),
                    custom,
                    arguments: arguments.to_owned(),
                    output: None,
                    requested_at: 0,
                })
            })
            .collect();
        let mut history = self.pending.take().unwrap_or_default();
        history.extend(output);
        self.history = history;
    }

    /// Answer a call that has no output yet. A later answer, such as a `wait_agent` result after
    /// new input already ended the wait, is dropped.
    pub(super) fn answer(&mut self, call_id: &str, output: String, is_error: bool) {
        self.finish_call(call_id, Value::String(output.clone()), output, is_error);
    }

    /// Answer a call that has no output yet with `output`, which clients see as `text`.
    fn finish_call(&mut self, call_id: &str, output: Value, text: String, is_error: bool) {
        if let Some(call) = self
            .calls
            .iter_mut()
            .find(|call| call.id == call_id && call.output.is_none())
        {
            self.ended.push(Event::ToolFinished {
                call_id: call_id.to_owned(),
                output: text,
                is_error,
            });
            call.output = Some(output);
        }
    }

    /// Set a call's output whose log row already holds its `ToolFinished` event.
    pub(super) fn set_output(&mut self, call_id: &str, output: Value) {
        if let Some(call) = self.calls.iter_mut().find(|call| call.id == call_id) {
            call.output = Some(output);
        }
    }

    /// Log rows for the answers given since the last call.
    pub(super) fn log_ended(&mut self) -> Vec<LogEntry> {
        std::mem::take(&mut self.ended)
            .into_iter()
            .map(|event| LogEntry::Log {
                event: Some(event),
                native: None,
            })
            .collect()
    }

    /// The outputs of the last model result's calls, in call order; unanswered calls read as
    /// Codex's own output for a call an interrupt aborted at `now`.
    fn outputs(&self, now: u64) -> Vec<Value> {
        self.calls
            .iter()
            .map(|call| {
                let output = call.output.clone().unwrap_or_else(|| {
                    let elapsed = now.saturating_sub(call.requested_at) as f64 / 1000.0;
                    Value::String(format!("aborted by user after {elapsed:.1}s"))
                });
                let kind = if call.custom {
                    "custom_tool_call_output"
                } else {
                    "function_call_output"
                };
                json!({ "type": kind, "call_id": call.id, "output": output })
            })
            .collect()
    }

    /// Every call has its output: they join the history, followed by anything injected while
    /// they ran.
    pub(super) fn close_calls(&mut self) {
        let outputs = self.outputs(0);
        self.history.extend(outputs);
        self.history.append(&mut self.inbox);
        self.calls.clear();
    }

    /// Interrupt the turn as Codex does, and return the items that joins to the history: every
    /// call's output, with aborted ones for calls still open, then the `<turn_aborted>` message.
    pub(super) fn abort(&mut self, now: u64) -> Vec<Value> {
        let mut items = self.outputs(now);
        for (call, item) in self.calls.iter().zip(&items) {
            if call.output.is_none() {
                self.ended.push(Event::ToolFinished {
                    call_id: call.id.clone(),
                    output: output_text(&item["output"]),
                    is_error: true,
                });
            }
        }
        items.push(json!({
            "type": "message",
            "role": "user",
            "content": [{ "type": "input_text", "text": TURN_ABORTED }],
        }));
        self.end_turn();
        self.history.extend(items.clone());
        items
    }

    /// The turn ended. Whatever it still waited for is abandoned; a model request that was never
    /// answered leaves its input as the history.
    pub(super) fn end_turn(&mut self) {
        self.in_turn = false;
        self.metadata.turn_time = None;
        self.compaction = None;
        if let Some(pending) = self.pending.take() {
            self.history = pending;
        }
        self.calls.clear();
        // Open questions outlive the turn; the user may still answer them. So do a running
        // cell's nested calls, whose `native` names the cell.
        self.requests
            .retain(|_, (request, awaiting)| match request {
                _ if matches!(awaiting, Some(Awaiting::Nested { .. })) => true,
                Request::Workspace(WorkspaceRequest {
                    tool: WorkspaceTool::Metadata,
                    ..
                }) => true,
                Request::Client(call) => call.name == tools::ASYNC_QUESTION,
                _ => false,
            });
    }
}

/// `text` with the content of every `<name>…</name>` element replaced by `value`.
fn replace_element(text: &str, name: &str, value: &str) -> String {
    let (open, close) = (format!("<{name}>"), format!("</{name}>"));
    let mut out = String::new();
    let mut rest = text;
    while let Some(start) = rest.find(&open) {
        let inner = start + open.len();
        let Some(end) = rest[inner..].find(&close) else {
            break;
        };
        out.push_str(&rest[..inner]);
        out.push_str(value);
        rest = &rest[inner + end..];
    }
    out.push_str(rest);
    out
}

/// `input` without the items in `range`, or `None` when it has no such items.
pub(super) fn without(input: &[Value], range: Range<usize>) -> Option<Vec<Value>> {
    let after = input.get(range.end..)?;
    Some(input[..range.start].iter().chain(after).cloned().collect())
}

/// The items a model result produced, from its `response.output_item.done` events.
pub(super) fn output_items(events: &[Value]) -> Vec<Value> {
    events
        .iter()
        .filter(|event| event["type"] == "response.output_item.done")
        .map(|event| event["item"].clone())
        .collect()
}
