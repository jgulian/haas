use std::{env, path::PathBuf, time::SystemTime};

use futures_util::{StreamExt, stream::FuturesUnordered};
use reqwest::Client;
use tempfile::TempDir;
use tokio::sync::{Mutex, mpsc};

use super::{
    controller::Controller,
    participant::{Manager, Participant, ParticipantCheckpoint},
};
use crate::{
    coordinator::leasing::{AgentId, Lease, LeaseTarget},
    domain::{Capabilities, Domain, DomainSave, Fault, FirecrackerSpecification, FirecrackerVm},
    harness::{
        Codex, EXEC_SERVER, FromHarness, Harness as _, HarnessConfiguration, MetadataUpdate,
        ToHarness, open_responses,
    },
    storage::{database::leases::ModelRequestHandler, file_store::FileStore},
    util::checkpoint_queue::Sent,
};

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
    codex: Option<Mutex<Codex>>,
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
        }
    }

    async fn restore(&self, _remote_checkpoint_root: &str) -> Harness {
        unimplemented!("restoring a harness")
    }
}

impl Participant for Harness {
    type Manager = HarnessManager;

    async fn boot(&mut self, at: SystemTime) -> Result<(), Fault> {
        let specification = FirecrackerSpecification::new(self.image.clone());
        let mut capabilities = Capabilities::new();
        Codex::setup_vm(&self.configuration, &mut capabilities);
        let vm = FirecrackerVm::create(specification, capabilities, self.directory.path()).await?;
        vm.boot(at).await?;
        let vm = self.vm.insert(vm);
        self.codex = Some(Mutex::new(Codex::start(&self.configuration, vm).await?));

        Ok(())
    }

    async fn run(&self, participant_controller: &mut Controller<'_>) -> Result<(), Fault> {
        let vm = self.vm.as_ref().expect("A harness runs once it's booted");
        let mut codex = self
            .codex
            .as_ref()
            .expect("A harness runs once it's booted")
            .lock()
            .await;
        let (mut to_workspace, mut from_workspace) =
            participant_controller.tunnel(EXEC_SERVER).await;
        let database = participant_controller.database().clone();
        let agent = self.agent.0 as i64;
        let session = database.instance_session(agent).await;
        // A booted harness hasn't been given any of its session's requests yet.
        let mut send_message_requests = database.listen_for_send_message_requests(session, 0).await;
        let (inbox_sender, mut inbox) = mpsc::unbounded_channel();
        let (requests, mut from_harness) = mpsc::unbounded_channel();
        let client = Client::new();
        let mut model_calls = FuturesUnordered::new();
        let running = codex.run(vm, &mut inbox, &requests);
        tokio::pin!(running);
        loop {
            tokio::select! {
                ran = &mut running => return ran.map_err(Fault::from),
                Some((call, response)) = model_calls.next() => {
                    inbox_sender
                        .send(ToHarness::ModelAnswer { call, response })
                        .expect("Codex's inbox stays open while it runs");
                }
                request = send_message_requests.next() => {
                    inbox_sender
                        .send(ToHarness::UserMessage(request.message))
                        .expect("Codex's inbox stays open while it runs");
                }
                () = participant_controller.run() => {
                    return Err(Fault::Tunnel("tunnel: The workspace closed its tunnel"));
                }
                sent = from_workspace.receive() => {
                    let Some(Sent::Message(message)) = sent else {
                        unreachable!("Nothing checkpoints the bridge yet, and it outlives this loop");
                    };
                    let message = rmpv::ext::from_value(message)
                        .expect("The workspace sends what it made from JSON");
                    inbox_sender
                        .send(ToHarness::FromCapability {
                            capability: EXEC_SERVER.into(),
                            message,
                        })
                        .expect("Codex's inbox stays open while it runs");
                }
                request = from_harness.recv() => {
                    match request.expect("Codex's requests stay open while it runs") {
                        FromHarness::ToCapability { message, .. } => {
                            let message = rmpv::ext::to_value(message)
                                .expect("A JSON value is a msgpack value");
                            to_workspace.send(message);
                        }
                        FromHarness::ModelCall { call, request, .. } => {
                            match &self.model_request_handler {
                                ModelRequestHandler::Remote { url, credentials } => model_calls
                                    .push(call_remote_model(&client, url, credentials, call, request)),
                            }
                        }
                        // Until checkpoints write the history, it's written each time a turn ends.
                        FromHarness::Metadata(MetadataUpdate::ThreadEnded(_)) => {
                            inbox_sender
                                .send(ToHarness::ReadHistory)
                                .expect("Codex's inbox stays open while it runs");
                        }
                        FromHarness::History(history) => {
                            database.set_agent_history(agent, &history).await
                        }
                        FromHarness::ClientToolCall { .. } | FromHarness::Metadata(_) => {}
                    }
                }
            }
        }
    }

    async fn pause_and_checkpoint(
        &self,
        participant_controller: &mut Controller<'_>,
        remote_checkpoint_root: &str,
        file_store: &impl FileStore,
    ) -> Result<SystemTime, Fault> {
        let vm = self
            .vm
            .as_ref()
            .expect("A harness checkpoints once it's booted");
        let domain = vm
            .checkpoint_and_pause(remote_checkpoint_root, file_store)
            .await?;
        let controller = participant_controller.checkpoint().await;
        let paused_at = domain.system_time();
        let _checkpoint = ParticipantCheckpoint { domain, controller };

        Ok(paused_at)
    }

    async fn resume(
        &self,
        _participant_controller: &mut Controller<'_>,
        _at: SystemTime,
    ) -> Result<(), Fault> {
        unimplemented!("resuming a harness")
    }

    async fn cleanup(self) {
        if let Some(vm) = self.vm {
            vm.kill().await;
        }
    }
}

async fn call_remote_model(
    client: &Client,
    url: &str,
    credentials: &str,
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
