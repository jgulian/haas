#[cfg(test)]
mod tests;

mod app_server;
mod capability;
mod json_socket;
mod mcp;
mod messages;
mod translation;

use std::collections::HashMap;

use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::{
    sync::mpsc::{self, UnboundedReceiver, UnboundedSender},
    task::JoinSet,
};

use self::{
    app_server::AppServer, capability::AppServerProgram, json_socket::JsonSocket, mcp::McpAnswer,
    messages::ServerMessage, translation::CodexTools,
};
use domain::capabilities::list::Capabilities;
use domain::{Domain, Fault};
use harness_standard::{
    FromHarness, Harness, HarnessConfiguration, HarnessFault, McpServer, MetadataUpdate,
    ROOT_AGENT_THREAD, ToHarness, UserMessage,
};
use network_relay::{Destination, HttpRequest, Match, NetworkRelay, RelayStream, Route, Routed};

pub use self::capability::ExecServerProgram;

pub const EXEC_SERVER: &str = "codex_exec_server";

pub struct Codex {
    app_server: AppServer,
    exec_server: Option<JsonSocket>,
    exec_server_connections: mpsc::UnboundedReceiver<RelayStream>,
    model: String,
    mcp_servers: HashMap<String, McpServer>,
    thread: Option<String>,
    turn: Option<String>,
    next_call: u64,
    model_calls: mpsc::UnboundedReceiver<HttpRequest>,
    unanswered_model_calls: HashMap<u64, (u64, CodexTools, open_responses::Request)>,
    model_calls_to_make_again: Vec<u64>,
    mcp_calls: mpsc::UnboundedReceiver<HttpRequest>,
    mcp_answers: JoinSet<McpAnswer>,
    _model_route: Routed,
    _exec_server_route: Routed,
    _mcp_route: Routed,
}

#[derive(Serialize, Deserialize)]
pub struct CodexSave {
    model: String,
    mcp_servers: HashMap<String, McpServer>,
    thread: Option<String>,
    turn: Option<String>,
    next_call: u64,
    unanswered_model_calls: HashMap<u64, (u64, CodexTools, open_responses::Request)>,
    exec_server_connection: Option<u64>,
}

impl Codex {
    async fn send(&mut self, message: &str) -> Result<(), Fault> {
        let thread = self
            .thread
            .as_ref()
            .expect("Codex starts its thread before it reads its inbox");

        self.app_server.start_turn(thread, message).await
    }

    /// The thread's turns so far, from [`AppServer::read_turns`].
    async fn history(&mut self) -> Result<Vec<Value>, Fault> {
        let thread = self
            .thread
            .as_ref()
            .expect("Codex starts its thread before it reads its inbox");

        self.app_server.read_turns(thread).await
    }

    async fn interrupt(&mut self) -> Result<(), Fault> {
        let (Some(thread), Some(turn)) = (&self.thread, &self.turn) else {
            return Ok(());
        };

        self.app_server.interrupt_turn(thread, turn).await
    }

    fn answer_model_call(
        &mut self,
        relay: &NetworkRelay,
        call: u64,
        response: open_responses::Response,
    ) {
        let (connection, tools, _) = self
            .unanswered_model_calls
            .remove(&call)
            .expect("A model answer is for a model call Codex made");
        let stream = translation::model_answer(&tools, response);

        relay.respond(connection, 200, &[("content-type", "text/event-stream")]);
        relay.body(connection, stream.as_bytes());
        relay.end(connection);
    }

    fn next_call(&mut self) -> u64 {
        let call = self.next_call;
        self.next_call += 1;

        call
    }
}

impl Harness for Codex {
    type State = CodexSave;

    fn setup_vm(setup: &HarnessConfiguration, capabilities: &mut Capabilities) {
        capabilities.add(AppServerProgram::new(setup));
    }

    async fn start(setup: &HarnessConfiguration, vm: &impl Domain) -> Result<Codex, HarnessFault> {
        let never_ran = CodexSave {
            model: setup.model.clone(),
            mcp_servers: setup.mcp_servers.clone(),
            thread: None,
            turn: None,
            next_call: 0,
            unanswered_model_calls: HashMap::new(),
            exec_server_connection: None,
        };

        Codex::restore(never_ran, vm).await
    }

    async fn restore(state: CodexSave, vm: &impl Domain) -> Result<Codex, HarnessFault> {
        let relay = network_relay(vm);
        let (model_requests, model_calls) = mpsc::unbounded_channel();
        let model_route = relay.add(Route {
            matches: Match::Path("/v1/".into()),
            to: Destination::Requests(model_requests),
        });
        let (exec_server_streams, exec_server_connections) = mpsc::unbounded_channel();
        let exec_server_route = relay.add(Route {
            matches: Match::Path("/exec".into()),
            to: Destination::Streams(exec_server_streams),
        });
        let (mcp_requests, mcp_calls) = mpsc::unbounded_channel();
        let mcp_route = relay.add(Route {
            matches: Match::Path(mcp::PATH.into()),
            to: Destination::Requests(mcp_requests),
        });

        let mut app_server = AppServer::connect(relay).await?;
        if let Some(thread) = &state.thread {
            app_server.resume_thread(thread).await?;
        }
        let exec_server = match state.exec_server_connection {
            Some(connection) => Some(JsonSocket::resume(relay.resume_stream(connection)).await),
            None => None,
        };

        Ok(Codex {
            app_server,
            exec_server,
            exec_server_connections,
            model: state.model,
            mcp_servers: state.mcp_servers,
            thread: state.thread,
            turn: state.turn,
            next_call: state.next_call,
            model_calls,
            model_calls_to_make_again: state.unanswered_model_calls.keys().copied().collect(),
            unanswered_model_calls: state.unanswered_model_calls,
            mcp_calls,
            mcp_answers: JoinSet::new(),
            _model_route: model_route,
            _exec_server_route: exec_server_route,
            _mcp_route: mcp_route,
        })
    }

    async fn run(
        &mut self,
        vm: &impl Domain,
        inbox: &mut UnboundedReceiver<ToHarness>,
        requests: &UnboundedSender<FromHarness>,
    ) -> Result<(), HarnessFault> {
        let relay = network_relay(vm);
        let client = Client::new();
        if self.thread.is_none() {
            self.thread = Some(self.app_server.start_thread(&self.model).await?);
        }
        for call in self.model_calls_to_make_again.drain(..) {
            let (_, _, request) = &self.unanswered_model_calls[&call];
            let _ = requests.send(FromHarness::ModelCall {
                call,
                thread: ROOT_AGENT_THREAD,
                request: request.clone(),
            });
        }
        loop {
            tokio::select! {
                biased;
                message = self.app_server.next_message() => match message? {
                    ServerMessage::TurnStarted { params } => self.turn = Some(params.turn.id),
                    ServerMessage::TurnCompleted => {
                        self.turn = None;
                        let _ = requests.send(FromHarness::Metadata(MetadataUpdate::ThreadEnded(
                            ROOT_AGENT_THREAD,
                        )));
                    }
                    ServerMessage::Unhandled => {}
                },
                Some(connection) = self.exec_server_connections.recv() => {
                    self.exec_server = Some(JsonSocket::accept(connection).await?);
                }
                message = async {
                    self.exec_server
                        .as_mut()
                        .expect("Codex reads its exec server once it's connected")
                        .receive()
                        .await
                },
                    if self.exec_server.is_some() =>
                {
                    let _ = requests.send(FromHarness::ToCapability {
                        capability: EXEC_SERVER.into(),
                        message: message?,
                    });
                }
                Some(model_call) = self.model_calls.recv() => {
                    let (request, tools) =
                        translation::model_call(&model_call.body).map_err(|_| {
                            Fault::Guest("codex app server: A model call we can't read")
                        })?;
                    let call = self.next_call();
                    self.unanswered_model_calls
                        .insert(call, (model_call.id, tools, request.clone()));
                    let _ = requests.send(FromHarness::ModelCall {
                        call,
                        thread: ROOT_AGENT_THREAD,
                        request,
                    });
                }
                Some(request) = self.mcp_calls.recv() => {
                    self.mcp_answers.spawn(McpAnswer::fetch(&client, &self.mcp_servers, request));
                }
                Some(answer) = self.mcp_answers.join_next() => {
                    answer.expect("Forwarding an MCP request doesn't panic").send(relay)
                }
                message = inbox.recv() => match message {
                    Some(ToHarness::UserMessage(UserMessage::Steer { text, interrupt })) => {
                        if interrupt {
                            self.interrupt().await?;
                        }
                        self.send(&text).await?
                    }
                    Some(ToHarness::UserMessage(UserMessage::Interrupt)) => {
                        self.interrupt().await?
                    }
                    Some(ToHarness::ReadHistory) => {
                        let history = self.history().await?;
                        let _ = requests.send(FromHarness::History(history));
                    }
                    Some(ToHarness::ModelAnswer { call, response }) => {
                        self.answer_model_call(relay, call, response)
                    }
                    Some(ToHarness::FromCapability { capability, message }) => {
                        assert_eq!(capability, EXEC_SERVER, "Codex hears only from its exec server");
                        self.exec_server
                            .as_mut()
                            .expect("The exec server answers a connection Codex opened")
                            .send(message)
                            .await?
                    }
                    None => return Ok(()),
                },
            }
        }
    }

    async fn checkpoint(&self) -> Result<CodexSave, HarnessFault> {
        Ok(CodexSave {
            model: self.model.clone(),
            mcp_servers: self.mcp_servers.clone(),
            thread: self.thread.clone(),
            turn: self.turn.clone(),
            next_call: self.next_call,
            unanswered_model_calls: self.unanswered_model_calls.clone(),
            exec_server_connection: self.exec_server.as_ref().map(JsonSocket::connection),
        })
    }
}

fn network_relay(vm: &impl Domain) -> &NetworkRelay {
    vm.get_capability::<NetworkRelay>()
        .expect("A harness VM has the network relay")
}
