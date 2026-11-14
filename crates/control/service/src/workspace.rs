use std::{env, num::NonZeroU32, path::PathBuf, time::SystemTime};

use rmpv::Value;
use tempfile::TempDir;
use tokio::sync::oneshot;

use super::{
    controller::Controller,
    participant::{Manager, Participant, ParticipantCheckpoint},
};
use checkpoint_queue::{CheckpointedReceiver, CheckpointedSender};
use codex::{EXEC_SERVER, ExecServerProgram};
use coordinator::leasing::Lease;
use domain::capabilities::list::Capabilities;
use domain::{Domain, DomainSave, Fault};
use file_store::FileStore;
use guest_tools::GuestTools;
use network_relay::NetworkRelay;
use qemu::{QemuSpecification, QemuVm, Resources};
use sessions::leases::InstanceConfig;

const MIB_PER_GIB: NonZeroU32 = NonZeroU32::new(1024).unwrap();

/// What a workspace worker keeps for the workspaces it runs.
pub(super) struct WorkspaceManager {
    image: PathBuf,
}

/// A workspace's VM.
pub(super) struct Workspace {
    image: PathBuf,
    resources: Resources,
    directory: TempDir,
    vm: Option<QemuVm>,
    harness_tunnel: Option<(CheckpointedSender<Value>, CheckpointedReceiver<Value>)>,
}

impl WorkspaceManager {
    pub(super) fn from_env() -> WorkspaceManager {
        let image = env::var("HAAS_WORKSPACE_IMAGE")
            .expect("HAAS_WORKSPACE_IMAGE names the workspace image's directory");

        WorkspaceManager {
            image: image.into(),
        }
    }
}

impl Manager for WorkspaceManager {
    type Participant = Workspace;

    async fn create(&self, lease: &Lease) -> Workspace {
        let InstanceConfig::Workspace {
            memory_gbs,
            cpus,
            disk_gbs,
        } = lease.instance_config().await
        else {
            panic!("A workspace worker's lease is on a workspace");
        };

        Workspace {
            image: self.image.clone(),
            resources: Resources {
                cpus,
                memory_mib: NonZeroU32::from(memory_gbs).saturating_mul(MIB_PER_GIB),
                disk_gib: disk_gbs,
            },
            directory: tempfile::tempdir().expect("A temporary directory can be made"),
            vm: None,
            harness_tunnel: None,
        }
    }

    async fn restore(&self, _remote_checkpoint_root: &str) -> Workspace {
        unimplemented!("restoring a workspace")
    }
}

impl Participant for Workspace {
    type Manager = WorkspaceManager;

    async fn boot(
        &mut self,
        participant_controller: &mut Controller<'_>,
        at: SystemTime,
    ) -> Result<(), Fault> {
        let specification = QemuSpecification::new(self.image.clone(), None, self.resources);
        let mut capabilities = Capabilities::new();
        capabilities.add(GuestTools::default());
        capabilities.add(NetworkRelay::new());
        capabilities.add(ExecServerProgram::default());
        let vm = QemuVm::create(specification, capabilities, self.directory.path()).await?;
        vm.boot(at).await?;
        self.vm = Some(vm);
        let harness_tunnel = participant_controller.tunnel(EXEC_SERVER).await;
        self.harness_tunnel = Some(harness_tunnel);

        Ok(())
    }

    async fn run(
        &mut self,
        participant_controller: &mut Controller<'_>,
        mut checkpoint_requested: oneshot::Receiver<(String, &impl FileStore)>,
        system_time: SystemTime,
    ) -> Result<SystemTime, Fault> {
        let vm = self.vm.as_ref().expect("A workspace runs once it's booted");
        if vm.metadata().await?.state.paused {
            vm.resume(system_time).await?;
        }

        let exec_server = vm
            .get_capability::<ExecServerProgram>()
            .expect("A workspace VM has the exec server");
        let (to_harness, from_harness) = self
            .harness_tunnel
            .as_mut()
            .expect("A workspace runs once it's booted");
        let (remote_checkpoint_root, file_store) = loop {
            tokio::select! {
                () = participant_controller.run() => {
                    return Err(Fault::Tunnel("tunnel: The harness closed its tunnel"));
                }
                sent = from_harness.receive() => {
                    let Some(message) = sent else {
                        unreachable!("The bridge outlives this loop");
                    };
                    let message = rmpv::ext::from_value(message)
                        .expect("The harness sends what it made from JSON");
                    exec_server.send(message).await;
                }
                message = exec_server.receive() => {
                    let message = rmpv::ext::to_value(message?)
                        .expect("A JSON value is a msgpack value");
                    to_harness.send(message);
                }
                request = &mut checkpoint_requested => {
                    break request.expect("A checkpoint can be requested while a workspace runs");
                }
            }
        };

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
