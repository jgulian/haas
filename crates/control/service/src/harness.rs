use std::{env, path::PathBuf, time::SystemTime};

use futures_util::{StreamExt, future::BoxFuture, stream::FuturesUnordered};
use reqwest::Client;
use rmpv::Value;
use tempfile::TempDir;
use tokio::sync::{mpsc, oneshot};

use super::{
    controller::Controller,
    participant::{Manager, Participant, ParticipantCheckpoint},
};
use ::harness::{FromHarness, Harness as _, HarnessConfiguration, MetadataUpdate, ToHarness};
use checkpoint_queue::{CheckpointedReceiver, CheckpointedSender};
use codex::{Codex, EXEC_SERVER};
use coordinator::leasing::Lease;
use domain::capabilities::list::Capabilities;
use domain::{Domain, DomainSave, Fault};
use file_store::FileStore;
use firecracker::{FirecrackerSpecification, FirecrackerVm};
use guest_tools::GuestTools;
use network_relay::NetworkRelay;
use sessions::leases::{AgentId, LeaseTarget, ModelRequestHandler};
use sessions::send_message_requests::SendMessageListener;

/// What a harness worker keeps for the agents it runs.
pub(super) struct HarnessManager {
    image: PathBuf,
}

/// An agent's VM and the harness running in it.
pub(super) struct Harness {
    agent: AgentId,
    image: PathBuf,
    configuration: HarnessConfiguration,
    model_request_handler: ModelRequestHandler,
    directory: TempDir,
    vm: Option<FirecrackerVm>,
    codex: Option<Codex>,
    workspace_tunnel: Option<(CheckpointedSender<Value>, CheckpointedReceiver<Value>)>,
    send_message_requests: Option<SendMessageListener>,
    to_codex: mpsc::UnboundedSender<ToHarness>,
    codex_inbox: mpsc::UnboundedReceiver<ToHarness>,
    codex_requests: mpsc::UnboundedSender<FromHarness>,
    from_codex: mpsc::UnboundedReceiver<FromHarness>,
    model_calls: FuturesUnordered<BoxFuture<'static, (u64, open_responses::Response)>>,
}

impl HarnessManager {
    pub(super) fn from_env() -> HarnessManager {
        let image = env::var("HAAS_HARNESS_IMAGE")
            .expect("HAAS_HARNESS_IMAGE names the harness image's directory");

        HarnessManager {
            image: image.into(),
        }
    }
}

impl Manager for HarnessManager {
    type Participant = Harness;

    async fn create(&self, lease: &Lease) -> Harness {
        let LeaseTarget::Agent(agent) = lease.target() else {
            unreachable!("A harness worker leases only agents");
        };
        let metadata = lease.session_metadata().await;
        let (to_codex, codex_inbox) = mpsc::unbounded_channel();
        let (codex_requests, from_codex) = mpsc::unbounded_channel();

        Harness {
            agent,
            image: self.image.clone(),
            configuration: HarnessConfiguration {
                model: metadata.harness_model,
                reasoning_effort: metadata.reasoning_effort,
                context_window: metadata.context_window,
                tools: metadata.tools,
            },
            model_request_handler: metadata.model_request_handler,
            directory: tempfile::tempdir().expect("A temporary directory can be made"),
            vm: None,
            codex: None,
            workspace_tunnel: None,
            send_message_requests: None,
            to_codex,
            codex_inbox,
            codex_requests,
            from_codex,
            model_calls: FuturesUnordered::new(),
        }
    }

    async fn restore(&self, _remote_checkpoint_root: &str) -> Harness {
        unimplemented!("restoring a harness")
    }
}

impl Participant for Harness {
    type Manager = HarnessManager;

    async fn boot(
        &mut self,
        participant_controller: &mut Controller<'_>,
        at: SystemTime,
    ) -> Result<(), Fault> {
        let specification = FirecrackerSpecification::new(self.image.clone());
        let mut capabilities = Capabilities::new();
        capabilities.add(GuestTools::default());
        capabilities.add(NetworkRelay::new());
        Codex::setup_vm(&self.configuration, &mut capabilities);
        let vm = FirecrackerVm::create(specification, capabilities, self.directory.path()).await?;
        vm.boot(at).await?;
        let vm = self.vm.insert(vm);
        self.codex = Some(Codex::start(&self.configuration, vm).await?);
        let workspace_tunnel = participant_controller.tunnel(EXEC_SERVER).await;
        self.workspace_tunnel = Some(workspace_tunnel);
        let database = participant_controller.database();
        let session = database.instance_session(self.agent.0 as i64).await;
        // A booted harness hasn't been given any of its session's requests yet.
        let send_message_requests = database.listen_for_send_message_requests(session, 0).await;
        self.send_message_requests = Some(send_message_requests);

        Ok(())
    }

    async fn run(
        &mut self,
        participant_controller: &mut Controller<'_>,
        mut checkpoint_requested: oneshot::Receiver<(String, &impl FileStore)>,
        system_time: SystemTime,
    ) -> Result<SystemTime, Fault> {
        let vm = self.vm.as_ref().expect("A harness runs once it's booted");
        if vm.metadata().await?.state.paused {
            vm.resume(system_time).await?;
        }

        let codex = self
            .codex
            .as_mut()
            .expect("A harness runs once it's booted");
        let (to_workspace, from_workspace) = self
            .workspace_tunnel
            .as_mut()
            .expect("A harness runs once it's booted");
        let send_message_requests = self
            .send_message_requests
            .as_mut()
            .expect("A harness runs once it's booted");
        let database = participant_controller.database().clone();
        let agent = self.agent.0 as i64;
        let client = Client::new();
        let mut running = Box::pin(codex.run(vm, &mut self.codex_inbox, &self.codex_requests));
        let (remote_checkpoint_root, file_store) = loop {
            tokio::select! {
                ran = &mut running => {
                    ran?;
                    unimplemented!("a harness shutting down on its own");
                }
                Some((call, response)) = self.model_calls.next() => {
                    self.to_codex
                        .send(ToHarness::ModelAnswer { call, response })
                        .expect("Codex's inbox stays open while it runs");
                }
                request = send_message_requests.next() => {
                    self.to_codex
                        .send(ToHarness::UserMessage(request.message))
                        .expect("Codex's inbox stays open while it runs");
                }
                () = participant_controller.run() => {
                    return Err(Fault::Tunnel("tunnel: The workspace closed its tunnel"));
                }
                sent = from_workspace.receive() => {
                    let Some(message) = sent else {
                        unreachable!("The bridge outlives this loop");
                    };
                    let message = rmpv::ext::from_value(message)
                        .expect("The workspace sends what it made from JSON");
                    self.to_codex
                        .send(ToHarness::FromCapability {
                            capability: EXEC_SERVER.into(),
                            message,
                        })
                        .expect("Codex's inbox stays open while it runs");
                }
                request = self.from_codex.recv() => {
                    match request.expect("Codex's requests stay open while it runs") {
                        FromHarness::ToCapability { message, .. } => {
                            let message = rmpv::ext::to_value(message)
                                .expect("A JSON value is a msgpack value");
                            to_workspace.send(message);
                        }
                        FromHarness::ModelCall { call, request, .. } => {
                            match &self.model_request_handler {
                                ModelRequestHandler::Remote { url, credentials } => {
                                    self.model_calls.push(Box::pin(call_remote_model(
                                        client.clone(),
                                        url.clone(),
                                        credentials.clone(),
                                        call,
                                        request,
                                    )));
                                }
                            }
                        }
                        // Until checkpoints write the history, it's written each time a turn ends.
                        FromHarness::Metadata(MetadataUpdate::ThreadEnded(_)) => {
                            self.to_codex
                                .send(ToHarness::ReadHistory)
                                .expect("Codex's inbox stays open while it runs");
                        }
                        FromHarness::History(history) => {
                            database.set_agent_history(agent, &history).await
                        }
                        FromHarness::ClientToolCall { .. } | FromHarness::Metadata(_) => {}
                    }
                }
                request = &mut checkpoint_requested => {
                    break request.expect("A checkpoint can be requested while a harness runs");
                }
            }
        };
        drop(running);

        let domain = vm
            .checkpoint_and_pause(&remote_checkpoint_root, file_store)
            .await?;
        let controller = participant_controller.checkpoint().await;
        let paused_at = domain.system_time();
        let checkpoint = ParticipantCheckpoint { domain, controller };
        checkpoint
            .put(self.directory.path(), &remote_checkpoint_root, file_store)
            .await?;

        Ok(paused_at)
    }

    async fn cleanup(self) {
        if let Some(vm) = self.vm {
            vm.kill().await;
        }
    }
}

async fn call_remote_model(
    client: Client,
    url: String,
    credentials: String,
    call: u64,
    mut request: open_responses::Request,
) -> (u64, open_responses::Response) {
    request.stream = Some(false);
    let answered = client
        .post(url)
        .bearer_auth(credentials)
        .json(&request)
        .send()
        .await
        .and_then(reqwest::Response::error_for_status);
    let response = match answered {
        Ok(answered) => answered.json().await,
        Err(error) => unimplemented!("a model request that fails: {error}"),
    };

    match response {
        Ok(response) => (call, response),
        Err(error) => unimplemented!("a model answer that can't be read: {error}"),
    }
}
