#[cfg(test)]
pub(super) mod tests;

mod app_server;
mod capability;
mod json_socket;
mod messages;

use std::collections::HashMap;

use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};

use self::{
    app_server::AppServer,
    capability::AppServerProgram,
    json_socket::JsonSocket,
    messages::{RequestId, ServerMessage},
};
use super::{
    open_responses,
    standard::{
        FromHarness, Harness, HarnessConfiguration, HarnessFault, MetadataUpdate,
        ROOT_AGENT_THREAD, ToHarness,
    },
};
use crate::domain::{
    Destination, Domain, DomainSpecification, GuestFault, HttpRequest, Match, NetworkRelay,
    RelayStream, Route, Routed,
};

const EXEC_SERVER: &str = "codex_exec_server";

pub(super) struct Codex {
    app_server: AppServer,
    exec_server: Option<JsonSocket>,
    exec_server_connections: mpsc::UnboundedReceiver<RelayStream>,
    tools: Vec<open_responses::FunctionTool>,
    thread: Option<String>,
    turn: Option<String>,
    next_call: u64,
    model_calls: mpsc::UnboundedReceiver<HttpRequest>,
    unanswered_model_calls: HashMap<u64, u64>,
    unanswered_tool_calls: HashMap<u64, RequestId>,
    _model_route: Routed,
    _exec_server_route: Routed,
}

impl Codex {
    async fn send(&mut self, message: &str) -> Result<(), GuestFault> {
        let thread = self
            .thread
            .as_ref()
            .expect("Codex starts its thread before it reads its inbox");

        self.app_server.start_turn(thread, message).await
    }

    async fn interrupt(&mut self) -> Result<(), GuestFault> {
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
        let request = self
            .unanswered_model_calls
            .remove(&call)
            .expect("A model answer is for a model call Codex made");
        let stream: String = response
            .stream()
            .iter()
            .map(open_responses::StreamEvent::server_sent_event)
            .collect();

        relay.respond(request, 200, &[("content-type", "text/event-stream")]);
        relay.body(request, stream.as_bytes());
        relay.end(request);
    }

    async fn answer_tool_call(
        &mut self,
        call: u64,
        result: &open_responses::FunctionCallOutput,
    ) -> Result<(), GuestFault> {
        let request = self
            .unanswered_tool_calls
            .remove(&call)
            .expect("A tool answer is for a tool call Codex made");

        self.app_server.answer_tool_call(request, result).await
    }

    fn next_call(&mut self) -> u64 {
        let call = self.next_call;
        self.next_call += 1;

        call
    }
}

impl Harness for Codex {
    type State = ();

    fn setup_vm(specification: &mut impl DomainSpecification) {
        specification.add_capability(AppServerProgram);
    }

    async fn start(setup: &HarnessConfiguration, vm: &impl Domain) -> Result<Codex, HarnessFault> {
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

        let app_server = AppServer::connect(relay).await?;

        Ok(Codex {
            app_server,
            exec_server: None,
            exec_server_connections,
            tools: setup.tools.clone(),
            thread: None,
            turn: None,
            next_call: 0,
            model_calls,
            unanswered_model_calls: HashMap::new(),
            unanswered_tool_calls: HashMap::new(),
            _model_route: model_route,
            _exec_server_route: exec_server_route,
        })
    }

    fn restore(_state: (), _vm: &impl Domain) -> Codex {
        unimplemented!("Restoring Codex")
    }

    async fn run(
        &mut self,
        vm: &impl Domain,
        inbox: &mut UnboundedReceiver<ToHarness>,
        requests: &UnboundedSender<FromHarness>,
    ) -> Result<(), HarnessFault> {
        let relay = network_relay(vm);
        if self.thread.is_none() {
            self.thread = Some(self.app_server.start_thread(&self.tools).await?);
        }
        loop {
            tokio::select! {
                biased;
                message = self.app_server.next_message() => match message? {
                    ServerMessage::ToolCall { id, params } => {
                        let call = self.next_call();
                        self.unanswered_tool_calls.insert(call, id);
                        let _ = requests.send(FromHarness::ClientToolCall {
                            call,
                            thread: ROOT_AGENT_THREAD,
                            tool_call: open_responses::FunctionCall {
                                id: None,
                                call_id: params.call_id,
                                name: params.tool,
                                arguments: params.arguments.to_string(),
                                status: None,
                            },
                        });
                    }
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
                    self.exec_server = Some(JsonSocket::accept(connection, EXEC_SERVER).await?);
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
                    let request = serde_json::from_slice(&model_call.body).map_err(|error| {
                        GuestFault(format!(
                            "codex app server: A model call we can't read: {error}"
                        ))
                    })?;
                    let call = self.next_call();
                    self.unanswered_model_calls.insert(call, model_call.id);
                    let _ = requests.send(FromHarness::ModelCall {
                        call,
                        thread: ROOT_AGENT_THREAD,
                        request,
                    });
                }
                message = inbox.recv() => match message {
                    Some(ToHarness::Message(message)) => self.send(&message).await?,
                    Some(ToHarness::Interrupt) => self.interrupt().await?,
                    Some(ToHarness::ModelAnswer { call, response }) => {
                        self.answer_model_call(relay, call, response)
                    }
                    Some(ToHarness::ToolAnswer { call, result }) => {
                        self.answer_tool_call(call, &result).await?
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

    async fn checkpoint(&self) -> Result<(), HarnessFault> {
        unimplemented!("Checkpointing Codex")
    }
}

fn network_relay(vm: &impl Domain) -> &NetworkRelay {
    vm.get_capability::<NetworkRelay>()
        .expect("A harness VM has the network relay")
}
