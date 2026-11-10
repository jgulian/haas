use std::{env, path::PathBuf, time::SystemTime};

use futures_util::{StreamExt, stream::FuturesUnordered};
use reqwest::Client;
use tempfile::TempDir;
use tokio::sync::{Mutex, mpsc};

use super::{
    controller::Controller,
    participant::{Manager, Participant},
    tunnel::TunnelTarget,
};
use crate::{
    api::API_STREAM,
    coordinator::leasing::Lease,
    domain::{Capabilities, Domain, Fault, FirecrackerSpecification, FirecrackerVm},
    harness::{
        Codex, EXEC_SERVER, FromHarness, Harness as _, HarnessConfiguration, ToHarness,
        open_responses,
    },
    storage::database::leases::ModelRequestHandler,
};

/// What a harness worker keeps for the agents it runs.
pub(super) struct HarnessManager {
    image: PathBuf,
}

/// An agent's VM and the harness running in it.
pub(super) struct Harness {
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
        let metadata = lease.session_metadata().await;

        Harness {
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
        let mut vm =
            FirecrackerVm::create(specification, capabilities, self.directory.path()).await?;
        vm.boot(at).await?;
        let vm = self.vm.insert(vm);
        self.codex = Some(Mutex::new(Codex::start(&self.configuration, vm).await?));

        Ok(())
    }

    async fn run(&self, participant_controller: &Controller) -> Result<(), Fault> {
        let vm = self.vm.as_ref().expect("A harness runs once it's booted");
        let mut codex = self
            .codex
            .as_ref()
            .expect("A harness runs once it's booted")
            .lock()
            .await;
        let api = participant_controller
            .tunnel(TunnelTarget::Api, API_STREAM)
            .await;
        let workspace = participant_controller
            .tunnel(TunnelTarget::Workspace, EXEC_SERVER)
            .await;
        workspace.remote::<(), ()>(()).await;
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
                message = api.receive() => {
                    inbox_sender
                        .send(message)
                        .expect("Codex's inbox stays open while it runs");
                }
                message = workspace.receive() => {
                    inbox_sender
                        .send(ToHarness::FromCapability {
                            capability: EXEC_SERVER.into(),
                            message,
                        })
                        .expect("Codex's inbox stays open while it runs");
                }
                request = from_harness.recv() => {
                    match request.expect("Codex's requests stay open while it runs") {
                        FromHarness::ToCapability { message, .. } => workspace.send(message).await,
                        FromHarness::ModelCall { call, request, .. } => {
                            match &self.model_request_handler {
                                ModelRequestHandler::Remote { url, credentials } => model_calls
                                    .push(call_remote_model(&client, url, credentials, call, request)),
                            }
                        }
                        FromHarness::ClientToolCall { .. } | FromHarness::Metadata(_) => {}
                    }
                }
            }
        }
    }

    async fn pause_and_checkpoint(&self, _remote_checkpoint_root: &str) -> Result<(), Fault> {
        unimplemented!("checkpointing a harness")
    }

    async fn resume(&self, _at: SystemTime) -> Result<(), Fault> {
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
