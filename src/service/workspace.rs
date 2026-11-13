use std::{env, num::NonZeroU32, path::PathBuf, time::SystemTime};

use tempfile::TempDir;

use super::{
    controller::Controller,
    participant::{Manager, Participant, ParticipantCheckpoint},
};
use crate::{
    coordinator::leasing::Lease,
    domain::{Capabilities, Domain, DomainSave, Fault, QemuSpecification, QemuVm, Resources},
    harness::{EXEC_SERVER, ExecServerProgram},
    storage::{database::leases::InstanceConfig, file_store::FileStore},
    util::checkpoint_queue::Sent,
};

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
        }
    }

    async fn restore(&self, _remote_checkpoint_root: &str) -> Workspace {
        unimplemented!("restoring a workspace")
    }
}

impl Participant for Workspace {
    type Manager = WorkspaceManager;

    async fn boot(&mut self, at: SystemTime) -> Result<(), Fault> {
        let specification = QemuSpecification::new(self.image.clone(), None, self.resources);
        let mut capabilities = Capabilities::new();
        capabilities.add(ExecServerProgram::default());
        let vm = QemuVm::create(specification, capabilities, self.directory.path()).await?;
        vm.boot(at).await?;
        self.vm = Some(vm);

        Ok(())
    }

    async fn run(&self, participant_controller: &mut Controller<'_>) -> Result<(), Fault> {
        let exec_server = self
            .vm
            .as_ref()
            .expect("A workspace runs once it's booted")
            .get_capability::<ExecServerProgram>()
            .expect("A workspace VM has the exec server");
        let (mut to_harness, mut from_harness) = participant_controller.tunnel(EXEC_SERVER).await;
        loop {
            tokio::select! {
                () = participant_controller.run() => {
                    return Err(Fault::Tunnel("tunnel: The harness closed its tunnel"));
                }
                sent = from_harness.receive() => {
                    let Some(Sent::Message(message)) = sent else {
                        unreachable!("Nothing checkpoints the bridge yet, and it outlives this loop");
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
            .expect("A workspace checkpoints once it's booted");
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
        unimplemented!("resuming a workspace")
    }

    async fn cleanup(self) {
        if let Some(vm) = self.vm {
            vm.kill().await;
        }
    }
}
