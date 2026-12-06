#[cfg(test)]
mod tests;

use std::{path::PathBuf, time::SystemTime};

use futures_util::{StreamExt, future::BoxFuture, stream::FuturesUnordered};
use reqwest::Client;
use rmpv::Value;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use tempfile::TempDir;
use tokio::sync::{mpsc, oneshot};

use super::database;
use super::database::{SendMessageListener, SendMessageNotifications};
use super::manager::HarnessManager;
use codex::{Codex, CodexSave, EXEC_SERVER};
use domain::capabilities::list::Capabilities;
use domain::{Domain, DomainSave, Fault};
use firecracker::{FirecrackerCheckpointState, FirecrackerSpecification, FirecrackerVm};
use guest_tools::GuestTools;
use harness_standard::{
    FromHarness, Harness as _, HarnessConfiguration, MetadataUpdate, ToHarness,
};
use network_relay::NetworkRelay;
use service_standard::{Controller, Participant, ParticipantCheckpoint};
use sessions::config::ModelRequestHandler;
use sessions::leases::AgentId;
use tunnel::{Tunnel, TunnelState};

/// The header each model call names its session in. A session restored from another's checkpoint
/// calls the model at that session's URL with its credentials, so the header is what tells them
/// apart.
const SESSION_HEADER: &str = "haas-session";

/// An agent's VM and the harness running in it.
pub struct Harness {
    agent: AgentId,
    session: i64,
    pool: PgPool,
    send_message_notifications: SendMessageNotifications,
    image: PathBuf,
    configuration: HarnessConfiguration,
    model_request_handler: ModelRequestHandler,
    directory: TempDir,
    vm: Option<FirecrackerVm>,
    codex: Option<Codex>,
    workspace_tunnel: Option<Tunnel<Value>>,
    send_message_requests: Option<SendMessageListener>,
    to_codex: mpsc::UnboundedSender<ToHarness>,
    codex_inbox: mpsc::UnboundedReceiver<ToHarness>,
    codex_requests: mpsc::UnboundedSender<FromHarness>,
    from_codex: mpsc::UnboundedReceiver<FromHarness>,
    model_calls: FuturesUnordered<BoxFuture<'static, (u64, open_responses::Response)>>,
}

#[derive(Serialize, Deserialize)]
struct HarnessSave {
    domain: FirecrackerCheckpointState,
    codex: CodexSave,
    send_message_requests_given: i64,
}

impl Harness {
    pub(super) fn new(
        agent: AgentId,
        session: i64,
        pool: PgPool,
        send_message_notifications: SendMessageNotifications,
        image: PathBuf,
        configuration: HarnessConfiguration,
        model_request_handler: ModelRequestHandler,
    ) -> Harness {
        let (to_codex, codex_inbox) = mpsc::unbounded_channel();
        let (codex_requests, from_codex) = mpsc::unbounded_channel();

        Harness {
            agent,
            session,
            pool,
            send_message_notifications,
            image,
            configuration,
            model_request_handler,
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

    pub(super) async fn restore(
        &mut self,
        participant_controller: &mut Controller<'_>,
        remote_checkpoint_root: &str,
        at: SystemTime,
    ) -> Result<(), Fault> {
        let file_store = participant_controller.file_store();
        let checkpoint: ParticipantCheckpoint<HarnessSave> =
            ParticipantCheckpoint::fetch(remote_checkpoint_root, file_store).await?;
        let saved = checkpoint.participant;

        let (specification, capabilities) = self.vm_setup();
        let vm = FirecrackerVm::restore(
            specification,
            capabilities,
            &saved.domain,
            remote_checkpoint_root,
            file_store,
            self.directory.path(),
        )
        .await?;
        vm.resume(at).await?;
        let vm = self.vm.insert(vm);
        self.codex = Some(Codex::restore(saved.codex, vm).await?);
        self.connect_to_session(
            participant_controller,
            Some(checkpoint.tunnel),
            saved.send_message_requests_given,
        )
        .await;

        Ok(())
    }

    fn vm_setup(&self) -> (FirecrackerSpecification, Capabilities) {
        let specification = FirecrackerSpecification::new(self.image.clone());
        let mut capabilities = Capabilities::new();
        capabilities.add(GuestTools::default());
        capabilities.add(NetworkRelay::new());
        Codex::setup_vm(&self.configuration, &mut capabilities);

        (specification, capabilities)
    }

    async fn connect_to_session(
        &mut self,
        participant_controller: &mut Controller<'_>,
        workspace_tunnel: Option<TunnelState<Value>>,
        send_message_requests_given: i64,
    ) {
        let workspace_tunnel = participant_controller
            .tunnel(EXEC_SERVER, workspace_tunnel)
            .await;
        self.workspace_tunnel = Some(workspace_tunnel);
        let send_message_requests = SendMessageListener::new(
            &self.send_message_notifications,
            self.session,
            send_message_requests_given,
        );
        self.send_message_requests = Some(send_message_requests);
    }
}

impl Participant for Harness {
    type Manager = HarnessManager;

    async fn boot(
        &mut self,
        participant_controller: &mut Controller<'_>,
        at: SystemTime,
    ) -> Result<(), Fault> {
        let (specification, capabilities) = self.vm_setup();
        let vm = FirecrackerVm::create(specification, capabilities, self.directory.path()).await?;
        vm.boot(at).await?;
        let vm = self.vm.insert(vm);
        self.codex = Some(Codex::start(&self.configuration, vm).await?);
        // A booted harness hasn't been given any of its session's requests yet.
        self.connect_to_session(participant_controller, None, 0)
            .await;

        Ok(())
    }

    async fn run(
        &mut self,
        participant_controller: &mut Controller<'_>,
        mut checkpoint_requested: oneshot::Receiver<String>,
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
        let workspace_tunnel = self
            .workspace_tunnel
            .as_mut()
            .expect("A harness runs once it's booted");
        let send_message_requests = self
            .send_message_requests
            .as_mut()
            .expect("A harness runs once it's booted");
        let agent = self.agent.0 as i64;
        let client = Client::new();
        let mut turn_ended = false;
        let mut running = Box::pin(codex.run(vm, &mut self.codex_inbox, &self.codex_requests));
        let remote_checkpoint_root = loop {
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
                message = send_message_requests.next(&self.pool) => {
                    self.to_codex
                        .send(ToHarness::UserMessage(message))
                        .expect("Codex's inbox stays open while it runs");
                }
                sent = workspace_tunnel.from_other_end.receive() => {
                    let Some(message) = sent else {
                        return Err(Fault::Tunnel("tunnel: The workspace closed its tunnel"));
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
                            workspace_tunnel.to_other_end.send(message);
                        }
                        FromHarness::ModelCall { call, request, .. } => {
                            self.model_calls.push(call_model(
                                &self.model_request_handler,
                                &client,
                                self.session,
                                call,
                                request,
                            ));
                        }
                        FromHarness::Metadata(MetadataUpdate::ThreadEnded(_)) => {
                            turn_ended = true;
                            participant_controller.request_checkpoint(false).await;
                        }
                        FromHarness::History(history) => {
                            database::set_agent_history(&self.pool, agent, &history).await
                        }
                        FromHarness::Metadata(_) => {}
                    }
                }
                request = &mut checkpoint_requested => {
                    break request.expect("A checkpoint can be requested while a harness runs");
                }
            }
        };
        drop(running);

        let file_store = participant_controller.file_store();
        let codex = codex.checkpoint().await?;
        let send_message_requests_given = send_message_requests.last_given();
        let domain = vm
            .checkpoint_and_pause(&remote_checkpoint_root, file_store)
            .await?;
        let tunnel = workspace_tunnel.checkpoint().await;
        let paused_at = domain.system_time();
        let checkpoint = ParticipantCheckpoint {
            participant: HarnessSave {
                domain,
                codex,
                send_message_requests_given,
            },
            tunnel,
        };
        checkpoint.put(&remote_checkpoint_root, file_store).await?;
        if turn_ended { // TODO: race condition?
            self.to_codex
                .send(ToHarness::ReadHistory)
                .expect("Codex's inbox stays open while it runs");
        }

        Ok(paused_at)
    }

    async fn cleanup(self) {
        if let Some(vm) = self.vm {
            vm.kill().await;
        }
    }
}

fn call_model(
    model_request_handler: &ModelRequestHandler,
    client: &Client,
    session: i64,
    call: u64,
    request: open_responses::Request,
) -> BoxFuture<'static, (u64, open_responses::Response)> {
    match model_request_handler {
        ModelRequestHandler::Remote { url, credentials } => Box::pin(call_remote_model(
            client.clone(),
            url.clone(),
            credentials.clone(),
            session,
            call,
            request,
        )),
    }
}

/// Asks the model at `url` for `session`, naming the session in [`SESSION_HEADER`].
async fn call_remote_model(
    client: Client,
    url: String,
    credentials: String,
    session: i64,
    call: u64,
    mut request: open_responses::Request,
) -> (u64, open_responses::Response) {
    request.stream = Some(false);
    let answered = client
        .post(url)
        .bearer_auth(credentials)
        .header(SESSION_HEADER, session)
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
