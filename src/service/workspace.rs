use std::{env, num::NonZeroU32, path::PathBuf, time::SystemTime};

use serde_json::Value;
use tempfile::TempDir;

use super::{
    controller::Controller,
    participant::{Manager, Participant},
    tunnel::TunnelTarget,
};
use crate::{
    coordinator::leasing::Lease,
    domain::{Capabilities, Domain, Fault, QemuSpecification, QemuVm, Resources},
    harness::{EXEC_SERVER, ExecServerProgram},
    storage::database::leases::InstanceConfig,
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
        let mut vm = QemuVm::create(specification, capabilities, self.directory.path()).await?;
        vm.boot(at).await?;
        self.vm = Some(vm);

        Ok(())
    }

    async fn run(&self, participant_controller: &Controller) -> Result<(), Fault> {
        let exec_server = self
            .vm
            .as_ref()
            .expect("A workspace runs once it's booted")
            .get_capability::<ExecServerProgram>()
            .expect("A workspace VM has the exec server");
        let harness = participant_controller
            .tunnel(TunnelTarget::Harness, EXEC_SERVER)
            .await;
        harness.answer(|()| ()).await;
        loop {
            tokio::select! {
                message = harness.receive::<Value>() => exec_server.send(message).await,
                message = exec_server.receive() => harness.send(message?).await,
            }
        }
    }

    async fn pause_and_checkpoint(&self, _remote_checkpoint_root: &str) -> Result<(), Fault> {
        unimplemented!("checkpointing a workspace")
    }

    async fn resume(&self, _at: SystemTime) -> Result<(), Fault> {
        unimplemented!("resuming a workspace")
    }

    async fn cleanup(self) {
        if let Some(vm) = self.vm {
            vm.kill().await;
        }
    }
}
