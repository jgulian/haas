#[cfg(test)]
mod tests;

mod app_server;
mod messages;

use std::collections::HashMap;

use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};

use self::{
    app_server::AppServer,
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
    Destination, Domain, GuestFault, HttpRequest, Match, NetworkRelay, Route, Routed,
};

pub(super) struct Codex {
    app_server: AppServer,
    thread: String,
    turn: Option<String>,
    next_call: u64,
    model_calls: mpsc::UnboundedReceiver<HttpRequest>,
    unanswered_model_calls: HashMap<u64, u64>,
    unanswered_tool_calls: HashMap<u64, RequestId>,
    _model_route: Routed,
}

impl Codex {
    async fn send(&mut self, message: &str) -> Result<(), GuestFault> {
        let turn = self.app_server.start_turn(&self.thread, message).await?;
        self.turn = Some(turn);

        Ok(())
    }

    async fn interrupt(&mut self) -> Result<(), GuestFault> {
        let Some(turn) = &self.turn else {
            return Ok(());
        };

        self.app_server.interrupt_turn(&self.thread, turn).await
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

    async fn start(setup: &HarnessConfiguration, vm: &impl Domain) -> Result<Codex, HarnessFault> {
        let relay = network_relay(vm);
        let (model_requests, model_calls) = mpsc::unbounded_channel();
        let model_route = relay.add(Route {
            matches: Match::Path("/v1/".into()),
            to: Destination::Requests(model_requests),
        });

        let shell = vm.shell();
        let mut app_server = AppServer::start(&mut *shell.lock().await, relay).await?;
        let thread = app_server.start_thread(&setup.tools).await?;

        Ok(Codex {
            app_server,
            thread,
            turn: None,
            next_call: 0,
            model_calls,
            unanswered_model_calls: HashMap::new(),
            unanswered_tool_calls: HashMap::new(),
            _model_route: model_route,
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
        loop {
            tokio::select! {
                message = inbox.recv() => match message {
                    Some(ToHarness::Message(message)) => self.send(&message).await?,
                    Some(ToHarness::Interrupt) => self.interrupt().await?,
                    Some(ToHarness::ModelAnswer { call, response }) => {
                        self.answer_model_call(relay, call, response)
                    }
                    Some(ToHarness::ToolAnswer { call, result }) => {
                        self.answer_tool_call(call, &result).await?
                    }
                    Some(ToHarness::FromCapability { .. }) => unimplemented!("Codex's exec server"),
                    None => return Ok(()),
                },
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
                    ServerMessage::TurnCompleted => {
                        self.turn = None;
                        let _ = requests.send(FromHarness::Metadata(MetadataUpdate::ThreadEnded(
                            ROOT_AGENT_THREAD,
                        )));
                    }
                    ServerMessage::Unhandled => {}
                },
            }
        }
    }

    async fn checkpoint(&self) -> Result<(), HarnessFault> {
        unimplemented!("Checkpointing Codex")
    }
}

fn network_relay(vm: &impl Domain) -> &NetworkRelay {
    vm.capabilities()
        .network_relay()
        .expect("A harness VM has the network relay")
}
