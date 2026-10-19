//! A tree of Codex threads, all in one `codex app-server` in one harness microVM, as the harness
//! manager runs it: [`CodexHarness::open`] brings the tree back from its logs, and
//! [`CodexTree`] turns what Codex does into what the manager logs and answers.
//!
//! Each rollout line becomes a `log` row of its thread, and each thing Codex asks for, a call:
//! a model call through [`relay::model`], an exec-server request through [`exec_server`] or a
//! call to one of the thread's own tools. A call is placed in the thread that made it: a model
//! call names its thread as its `prompt_cache_key`, which Codex sets to the thread's ID, a
//! process's start names its thread and its other requests follow it, and a tool call names its
//! thread. A child Codex starts is created in HaaS when its rollout file appears, and nothing is
//! logged in it, or asked for it, until it has its ID: a call naming a thread whose rollout file
//! hasn't appeared yet waits for it.
//!
//! Codex answers some of HaaS's requests, such as a thread's start, only once its exec-server's
//! calls are answered, so nothing waits on Codex outside [`Tree::next`].
//!
//! Known gap: an exec-server request that names no thread, such as a file operation or the
//! session's own, is placed in the root's log, whichever thread it is for.
//!
//! [`relay::model`]: crate::harness::relay::model
#[cfg(test)]
mod tests;

use std::collections::{HashMap, HashSet, VecDeque};

use anyhow::{Context, Result, bail};
use chrono::Utc;
use futures_util::{
    FutureExt, StreamExt, TryFutureExt, future::BoxFuture, stream::FuturesUnordered,
};
use serde::Deserialize;
use serde_json::Value;
use tokio::sync::oneshot::error::RecvError;

use super::{
    CodexToolCall,
    app_server::{AppServer, CodexMessage, DynamicToolCall, ModelProvider},
    exec_server::{self, ExecRequest, ExecServer},
    openai::{Login, OpenAiProxy},
    rebuild::{Rebuilt, rebuild},
    rollout::{Rollouts, Written},
    vm::{AUTH_FILE, CodexVm, OpenAiAccess},
};
use crate::{
    database::{HarnessEndpoint, ModelCaller, ThreadId},
    harness::{
        contract::{
            ChildThread, Harness, HarnessLog, LogEntry, Next, Request, Response, ThreadLog,
            ThreadRequest, ToolDefinition, Tree,
        },
        firecracker::{MicroVm, Mirror},
        relay::{
            Call,
            model::{self, ModelRelay},
        },
    },
    tools::{WorkspaceResult, WorkspaceTool},
    workspace::qemu::GUEST_WORKSPACE,
};

/// Codex, as the harness manager configures it.
#[derive(Clone, Debug)]
pub(in crate::harness) struct CodexHarness {
    /// What proprietary threads sign in with; without it, they can't run.
    pub(in crate::harness) login: Option<Login>,
}

/// A running tree of Codex threads. Owns the microVM, Codex in it, and the endpoints it reaches.
pub(in crate::harness) struct CodexTree {
    codex: CodexVm,
    app_server: AppServer,
    rollouts: Rollouts,
    mirror: Mirror,
    model: ModelRelay,
    exec: ExecServer,
    /// Kept so a proprietary tree's way out lasts as long as the tree.
    _proxy: Option<OpenAiProxy>,
    /// The login the guest's refreshed copy is written back to, for a proprietary tree.
    login: Option<Login>,
    root: ThreadId,
    /// HaaS's ID of each Codex thread that has one, by Codex's.
    threads: HashMap<String, ThreadId>,
    /// Codex's ID of each thread, by HaaS's. The root has none until Codex says it started.
    codex_threads: HashMap<ThreadId, String>,
    /// Each thread's turns, by Codex's ID.
    turns: HashMap<String, Turns>,
    /// The thread each process runs for, by its exec-server ID: `None` for the root's place.
    processes: HashMap<String, Option<String>>,
    /// What threads waiting for their ID have to log and ask for, in order, by Codex's ID.
    unadopted: HashMap<String, Vec<Pending>>,
    /// The children among them whose ID was asked for.
    asked: HashSet<String>,
    /// The IDs being created for children, as they arrive.
    adoptions: FuturesUnordered<BoxFuture<'static, (String, Result<ThreadId, RecvError>)>>,
    /// The answers to the calls the manager holds, as they arrive.
    answers: FuturesUnordered<BoxFuture<'static, (Answering, Result<Response, RecvError>)>>,
    /// Codex's answers to HaaS's own requests, as they arrive.
    control: FuturesUnordered<BoxFuture<'static, Control>>,
    /// User messages and interrupts for the root, until Codex says it started.
    undelivered: Vec<Response>,
    /// What [`Tree::next`] returns before anything else, oldest first.
    ready: VecDeque<Next>,
}

/// Where one thread's turns stand.
#[derive(Default)]
struct Turns {
    /// The turn Codex runs, once it said it started.
    running: Option<String>,
    /// Turns HaaS started whose start isn't in the rollout yet.
    starting: u32,
    /// Whether the rollout's latest turn is open.
    open: bool,
}

/// Something a thread does before it has its ID.
enum Pending {
    Logs(Vec<HarnessLog>),
    Call(Box<PendingCall>),
}

/// A call a thread makes before it has its ID.
struct PendingCall {
    request: Request,
    native: Value,
    answering: Answering,
}

/// Who waits for a call's answer, and how it gets it.
enum Answering {
    Model(Call<Value, Vec<Value>>),
    Exec(Call<ExecRequest, WorkspaceResult>),
    Client(DynamicToolCall),
}

/// Codex's answer to one of HaaS's requests.
enum Control {
    /// The rebuilt threads were resumed, or the root started as the thread Codex names.
    Opened(Result<Option<String>>),
    /// A user message steered `thread`'s running turn, or the turn had ended.
    Steered {
        thread: String,
        text: String,
        steered: Result<()>,
    },
    /// A turn HaaS started started.
    Started(Result<()>),
    /// An interrupt stopped a turn, or the turn had ended.
    Interrupted(Result<()>),
}

/// The parameters of an exec-server request that names a process.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ProcessParams {
    process_id: String,
}

impl Harness for CodexHarness {
    type Tree = CodexTree;

    /// Rebuilds each thread whose log holds rollout lines (see [`rebuild`]), and starts the root
    /// working in the workspace when its log holds none yet. A child whose log holds none is
    /// left out, as the tree died before its first line was logged.
    async fn open(&self, microvm: MicroVm, threads: Vec<ThreadLog>) -> Result<CodexTree> {
        let root = threads.first().expect("a tree has a root").record.clone();
        assert!(
            root.parent_thread_id.is_none(),
            "a tree's first thread is its root"
        );
        let model = model::start().await?;
        let exec = exec_server::start().await?;
        let proprietary = root.metadata.model_calls
            == (ModelCaller::Harness {
                endpoint: HarnessEndpoint::Proprietary,
            });
        let login = match (proprietary, &self.login) {
            (false, _) => None,
            (true, Some(login)) => Some(login.clone()),
            (true, None) => {
                bail!(
                    "thread {} signs in to OpenAI, but no login is configured",
                    root.id.0
                )
            }
        };
        let proxy = match login {
            Some(_) => Some(OpenAiProxy::start().await?),
            None => None,
        };
        let auth = login.as_ref().map(Login::read).transpose()?;
        let openai = proxy
            .as_ref()
            .zip(auth.as_deref())
            .map(|(proxy, auth)| OpenAiAccess {
                auth,
                proxy: proxy.address(),
            });
        let codex = CodexVm::prepare(microvm, model.address(), exec.address(), openai).await?;
        let provider = match proprietary {
            true => ModelProvider::OpenAi,
            false => ModelProvider::Haas {
                url: CodexVm::model_url(),
            },
        };

        let logged: Vec<&ThreadLog> = threads
            .iter()
            .filter(|thread| {
                thread.rows.iter().any(|row| {
                    matches!(
                        row.entry,
                        LogEntry::Log {
                            native: Some(_),
                            ..
                        }
                    )
                })
            })
            .collect();
        let logs: Vec<&[_]> = logged.iter().map(|thread| thread.rows.as_slice()).collect();
        let Rebuilt {
            app_server,
            rollouts,
            mirror,
            threads: rebuilt,
            continued,
            resumed,
        } = rebuild(&codex, &provider, &logs, Utc::now()).await?;
        let ids: HashMap<String, ThreadId> = rebuilt
            .into_iter()
            .zip(logged.iter().map(|thread| thread.record.id))
            .collect();
        let turns = continued
            .into_iter()
            .map(|thread| {
                let turns = Turns {
                    starting: 1,
                    ..Turns::default()
                };
                (thread, turns)
            })
            .collect();
        let opened = match ids.values().any(|id| *id == root.id) {
            true => resumed.map_ok(|()| None).boxed(),
            false => {
                let tools = Vec::<ToolDefinition>::deserialize(&root.available_tools)
                    .expect("a thread's tools are the ToolDefinitions the API checked");
                app_server
                    .requests()
                    .start_thread(
                        &root.metadata.model,
                        GUEST_WORKSPACE,
                        &tools,
                        root.system_prompt.as_deref(),
                        root.metadata.reasoning_effort.as_deref(),
                        &provider,
                    )
                    .map_ok(Some)
                    .boxed()
            }
        };

        Ok(CodexTree {
            codex,
            app_server,
            rollouts,
            mirror,
            model,
            exec,
            _proxy: proxy,
            login,
            root: root.id,
            codex_threads: ids.iter().map(|(codex, id)| (*id, codex.clone())).collect(),
            threads: ids,
            turns,
            processes: HashMap::new(),
            unadopted: HashMap::new(),
            asked: HashSet::new(),
            adoptions: FuturesUnordered::new(),
            answers: FuturesUnordered::new(),
            control: [opened.map(Control::Opened).boxed()].into_iter().collect(),
            undelivered: Vec::new(),
            ready: VecDeque::new(),
        })
    }
}

impl Tree for CodexTree {
    /// Idle once no thread runs a turn or is about to, no call waits on its answer, no thread
    /// waits for its ID and Codex answered every request HaaS made.
    async fn next(&mut self) -> Result<Next> {
        loop {
            if let Some(next) = self.ready.pop_front() {
                return Ok(next);
            }
            if self.is_idle() {
                return Ok(Next::Idle);
            }
            tokio::select! {
                written = self.rollouts.next() => self.written(written?)?,
                message = self.app_server.next_message() => self.message(message?),
                call = self.model.next_call() => self.model_call(call?),
                call = self.exec.next_call() => self.exec_call(call?),
                change = self.mirror.next() => {
                    let change = change?;
                    change.apply(self.codex.home())?;
                    if let Some(login) = &self.login
                        && change.path.as_os_str() == AUTH_FILE
                    {
                        login.write_back(&self.codex.home().join(AUTH_FILE))?;
                    }
                }
                Some((answering, answer)) = self.answers.next() => {
                    self.answered(answering, answer)?;
                }
                Some((thread, adopted)) = self.adoptions.next() => {
                    let adopted = adopted.context("the harness manager dropped a child")?;
                    self.adopted(thread, adopted);
                }
                Some(control) = self.control.next() => self.controlled(control)?,
            }
        }
    }

    /// See [`CodexTree::give`]; Codex's answer comes through [`Tree::next`].
    async fn deliver(&mut self, thread: ThreadId, response: Response) -> Result<()> {
        self.give(thread, response);
        Ok(())
    }

    async fn freeze(self) -> Result<()> {
        self.codex.shutdown().await
    }
}

impl CodexTree {
    /// Gives `thread` a user message, which joins the thread's running turn or starts one, or an
    /// interrupt, which stops the running turn and does nothing without one.
    fn give(&mut self, thread: ThreadId, response: Response) {
        let Some(codex_thread) = self.codex_threads.get(&thread).cloned() else {
            assert_eq!(thread, self.root, "only the root has no Codex ID yet");
            self.undelivered.push(response);
            return;
        };
        let turns = self.turns.entry(codex_thread.clone()).or_default();
        let requests = self.app_server.requests();
        match response {
            Response::UserMessage { text, .. } => match turns.running.clone() {
                Some(turn) => {
                    let steered = requests.steer_turn(&codex_thread, &turn, &text);
                    self.control.push(
                        steered
                            .map(|steered| Control::Steered {
                                thread: codex_thread,
                                text,
                                steered,
                            })
                            .boxed(),
                    );
                }
                None => self.start_turn(&codex_thread, &text),
            },
            Response::Interrupt { .. } => {
                if let Some(turn) = &turns.running {
                    let interrupted = requests.interrupt_turn(&codex_thread, turn);
                    self.control
                        .push(interrupted.map(Control::Interrupted).boxed());
                }
            }
            other => panic!(
                "the harness manager delivers only user messages and interrupts, not {other:?}"
            ),
        }
    }

    fn is_idle(&self) -> bool {
        self.answers.is_empty()
            && self.adoptions.is_empty()
            && self.unadopted.is_empty()
            && self.control.is_empty()
            && self.undelivered.is_empty()
            && self
                .turns
                .values()
                .all(|turns| turns.starting == 0 && !turns.open)
    }

    /// Starts a turn on `thread` with the user's `text`.
    fn start_turn(&mut self, thread: &str, text: &str) {
        self.turns.entry(thread.to_owned()).or_default().starting += 1;
        let started = self.app_server.requests().start_turn(thread, Some(text));
        self.control
            .push(started.map_ok(|_| ()).map(Control::Started).boxed());
    }

    /// Follows up on Codex's answer to one of HaaS's requests.
    fn controlled(&mut self, control: Control) -> Result<()> {
        match control {
            Control::Opened(opened) => {
                if let Some(root) = opened? {
                    self.adopted(root, self.root);
                }
            }
            Control::Steered {
                steered: Err(error),
                thread,
                text,
            } => {
                // The turn ended before Codex saw the message, which starts one of its own.
                tracing::info!(%error, "a steered turn had ended");
                self.start_turn(&thread, &text);
            }
            Control::Steered {
                steered: Ok(()), ..
            } => {}
            Control::Started(started) => started?,
            Control::Interrupted(interrupted) => {
                if let Err(error) = interrupted {
                    tracing::info!(%error, "an interrupted turn had ended");
                }
            }
        }
        Ok(())
    }

    /// Logs the lines Codex wrote to one thread's rollout, and follows its turns through them.
    /// A child's first lines ask for its ID.
    ///
    /// # Errors
    /// Codex started a thread that isn't the root's or a known thread's child.
    fn written(&mut self, written: Written) -> Result<()> {
        let thread = written.thread.id;
        let turns = self.turns.entry(thread.clone()).or_default();
        for line in &written.lines {
            match (
                line.line["type"].as_str(),
                line.line["payload"]["type"].as_str(),
            ) {
                (Some("event_msg"), Some("task_started")) => {
                    turns.starting = turns.starting.saturating_sub(1);
                    turns.open = true;
                }
                (Some("event_msg"), Some("task_complete" | "turn_aborted")) => turns.open = false,
                _ => {}
            }
        }
        let session_meta = written
            .lines
            .first()
            .map(|line| line.line["payload"].clone());
        let logs = Pending::Logs(
            written
                .lines
                .into_iter()
                .map(|line| HarnessLog {
                    event: line.event,
                    native: line.line,
                    harness_time: line.harness_time,
                })
                .collect(),
        );
        if self.threads.contains_key(&thread) || self.asked.contains(&thread) {
            self.pend(Some(&thread), logs);
            return Ok(());
        }
        let Some(parent) = written.thread.parent else {
            if self.codex_threads.contains_key(&self.root) {
                bail!("Codex started thread {thread}, which HaaS didn't ask for");
            }
            // The root's first lines, before Codex answered its start.
            self.pend(Some(&thread), logs);
            self.adopted(thread, self.root);
            return Ok(());
        };
        let Some(parent) = self.threads.get(&parent) else {
            bail!("Codex started thread {thread} for {parent}, which has no ID yet");
        };
        let payload = session_meta.expect("a new rollout file starts with its session_meta");
        let (call, adopted) = Call::new(ChildThread {
            parent: *parent,
            name: payload["agent_nickname"].as_str().map(str::to_owned),
            agent: payload["agent_role"].as_str().map(str::to_owned),
        });
        self.ready.push_back(Next::Child(call));
        let child = thread.clone();
        self.adoptions
            .push(adopted.map(move |adopted| (child, adopted)).boxed());
        self.asked.insert(thread.clone());
        self.pend(Some(&thread), logs);
        Ok(())
    }

    /// Follows the turns Codex starts and ends, and asks for a call to one of a thread's tools.
    fn message(&mut self, message: CodexMessage) {
        match message {
            CodexMessage::ToolCall(call) => {
                let thread = call.tool_call.thread.clone();
                let native = serde_json::to_value(&call.tool_call).expect("a tool call encodes");
                let request = Request::Client(call.call.clone());
                self.pend(
                    Some(&thread),
                    Pending::Call(Box::new(PendingCall {
                        request,
                        native,
                        answering: Answering::Client(call),
                    })),
                );
            }
            CodexMessage::Notification(notification) => {
                let thread = notification.params["threadId"].as_str();
                let turn = notification.params["turn"]["id"].as_str();
                let (Some(thread), Some(turn)) = (thread, turn) else {
                    return;
                };
                let turns = self.turns.entry(thread.to_owned()).or_default();
                match notification.method.as_str() {
                    "turn/started" => turns.running = Some(turn.to_owned()),
                    "turn/completed" if turns.running.as_deref() == Some(turn) => {
                        turns.running = None;
                    }
                    _ => {}
                }
            }
        }
    }

    fn model_call(&mut self, call: Call<Value, Vec<Value>>) {
        let thread = call.request["prompt_cache_key"].as_str().map(str::to_owned);
        let request = Request::Model {
            body: call.request.clone(),
        };
        self.pend(
            thread.as_deref(),
            Pending::Call(Box::new(PendingCall {
                request,
                native: Value::Null,
                answering: Answering::Model(call),
            })),
        );
    }

    fn exec_call(&mut self, call: Call<ExecRequest, WorkspaceResult>) {
        let WorkspaceTool::Operation(operation) = &call.request.workspace.tool else {
            unreachable!("the exec-server asks only for operations");
        };
        let process = ProcessParams::deserialize(&operation.body["params"])
            .ok()
            .map(|params| params.process_id);
        let thread = match (&call.request.tool_call, &process) {
            (Some(tool_call), _) => Some(tool_call.thread.clone()),
            (None, Some(process)) => self.processes.get(process).cloned().flatten(),
            (None, None) => None,
        };
        if let (Some(process), Some("process/start")) = (process, operation.body["method"].as_str())
        {
            self.processes.insert(process, thread.clone());
        }
        let native =
            call.request
                .tool_call
                .as_ref()
                .map_or(Value::Null, |tool_call: &CodexToolCall| {
                    serde_json::to_value(tool_call).expect("a tool call encodes")
                });
        let request = Request::Workspace(call.request.workspace.clone());
        self.pend(
            thread.as_deref(),
            Pending::Call(Box::new(PendingCall {
                request,
                native,
                answering: Answering::Exec(call),
            })),
        );
    }

    /// Gives the answer the manager logged to whoever waits for it.
    ///
    /// # Errors
    /// Codex can't be written to.
    fn answered(
        &mut self,
        answering: Answering,
        answer: Result<Response, RecvError>,
    ) -> Result<()> {
        // A call the manager dropped unanswered is one the tree is being dropped with.
        let Ok(answer) = answer else {
            return Ok(());
        };
        match (answering, answer) {
            (Answering::Model(call), Response::Model { events }) => call.answer(events),
            (Answering::Exec(call), Response::Workspace { result, .. }) => call.answer(result),
            (Answering::Client(call), Response::Client(result)) => {
                self.app_server.requests().answer_tool_call(call, result)?;
            }
            (_, answer) => panic!("a call was answered with {answer:?}, which isn't its answer"),
        }
        Ok(())
    }

    /// Gives the Codex thread `thread` its ID, and lets out what it waited to do. The root's
    /// user messages go to it once it has one.
    fn adopted(&mut self, thread: String, id: ThreadId) {
        if let Some(adopted) = self.codex_threads.get(&id) {
            assert_eq!(*adopted, thread, "Codex names each thread with one ID");
            return;
        }
        self.threads.insert(thread.clone(), id);
        self.codex_threads.insert(id, thread.clone());
        self.asked.remove(&thread);
        for pending in self.unadopted.remove(&thread).unwrap_or_default() {
            self.pend(Some(&thread), pending);
        }
        if id == self.root {
            for response in std::mem::take(&mut self.undelivered) {
                self.give(id, response);
            }
        }
    }

    /// Lets `pending` out for `thread`, the root's place without one, or keeps it until the
    /// thread has its ID.
    fn pend(&mut self, thread: Option<&str>, pending: Pending) {
        let id = match thread {
            Some(thread) => match self.threads.get(thread) {
                Some(id) => *id,
                None => {
                    self.unadopted
                        .entry(thread.to_owned())
                        .or_default()
                        .push(pending);
                    return;
                }
            },
            None => self.root,
        };
        match pending {
            Pending::Logs(logs) => self.ready.push_back(Next::Logs { thread: id, logs }),
            Pending::Call(call) => {
                let PendingCall {
                    request,
                    native,
                    answering,
                } = *call;
                let (call, answer) = Call::new(ThreadRequest {
                    thread: id,
                    request,
                    native,
                });
                self.ready.push_back(Next::Call(call));
                self.answers
                    .push(answer.map(move |answer| (answering, answer)).boxed());
            }
        }
    }
}
