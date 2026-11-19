use std::{
    path::{Path, PathBuf},
    time::SystemTime,
};

use rmpv::Value;
use serde::Deserialize;
use tempfile::TempDir;
use tokio::sync::oneshot;

use super::manager::WorkspaceManager;
use checkpoint_queue::{CheckpointedReceiver, CheckpointedSender};
use codex::{EXEC_SERVER, ExecServerProgram};
use domain::capabilities::list::Capabilities;
use domain::{Domain, DomainControl, DomainSave, Fault};
use file_store::FileStore;
use guest_tools::GuestTools;
use network_relay::NetworkRelay;
use qemu::{QemuCheckpointState, QemuSpecification, QemuVm, Resources};
use service_standard::{Controller, Participant, ParticipantCheckpoint};

/// Where the agent's files are in the guest.
const WORKSPACE: &str = "/workspace";

/// A workspace's VM.
pub struct Workspace {
    session: i64,
    image: PathBuf,
    resources: Resources,
    directory: TempDir,
    vm: Option<QemuVm>,
    harness_tunnel: Option<(CheckpointedSender<Value>, CheckpointedReceiver<Value>)>,
}

impl Workspace {
    pub(super) fn new(session: i64, image: PathBuf, resources: Resources) -> Workspace {
        Workspace {
            session,
            image,
            resources,
            directory: tempfile::tempdir().expect("A temporary directory can be made"),
            vm: None,
            harness_tunnel: None,
        }
    }

    pub(super) async fn restore(
        &mut self,
        participant_controller: &mut Controller<'_>,
        remote_checkpoint_root: &str,
        file_store: &impl FileStore,
        at: SystemTime,
    ) -> Result<(), Fault> {
        let checkpoint: ParticipantCheckpoint<QemuCheckpointState> =
            ParticipantCheckpoint::fetch(remote_checkpoint_root, file_store).await?;

        let (specification, capabilities) = self.vm_setup();
        let vm = QemuVm::restore(
            specification,
            capabilities,
            &checkpoint.participant,
            remote_checkpoint_root,
            file_store,
            self.directory.path(),
        )
        .await?;
        vm.resume(at).await?;
        self.vm = Some(vm);
        let harness_tunnel = participant_controller.tunnel(EXEC_SERVER).await;
        self.harness_tunnel = Some(harness_tunnel);

        Ok(())
    }

    fn vm_setup(&self) -> (QemuSpecification, Capabilities) {
        let specification = QemuSpecification::new(self.image.clone(), self.resources);
        let mut capabilities = Capabilities::new();
        capabilities.add(GuestTools::default());
        capabilities.add(NetworkRelay::new());
        harness_control::configure_workspace(self.session, &mut capabilities);

        (specification, capabilities)
    }
}

impl Participant for Workspace {
    type Manager = WorkspaceManager;

    async fn boot(
        &mut self,
        participant_controller: &mut Controller<'_>,
        at: SystemTime,
    ) -> Result<(), Fault> {
        let (specification, capabilities) = self.vm_setup();
        let (uid, gid) = guest_user(&self.image).await?;
        let mut vm = QemuVm::create(specification, capabilities, self.directory.path()).await?;
        let drive = vm
            .control()
            .drive()
            .expect("A VM's drive is offline until it boots");
        let workspace = Path::new(WORKSPACE);
        drive
            .create_directory(workspace)
            .expect("A new VM's disk has room for an empty workspace");
        drive
            .set_owner(workspace, uid, gid)
            .expect("The workspace was just made");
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
        let checkpoint = ParticipantCheckpoint {
            participant: domain,
            controller,
        };
        checkpoint.put(&remote_checkpoint_root, file_store).await?;

        Ok(paused_at)
    }

    async fn cleanup(self) {
        if let Some(vm) = self.vm {
            vm.kill().await;
        }
    }
}

/// The uid and gid of the guest user, who owns the workspace's files, from the `metadata.json` in
/// the image directory `image`.
async fn guest_user(image: &Path) -> Result<(u32, u32), Fault> {
    let metadata = tokio::fs::read(image.join("metadata.json"))
        .await
        .map_err(|_| Fault::Domain("image: Reading metadata.json failed"))?;
    let metadata: serde_json::Value = serde_json::from_slice(&metadata)
        .map_err(|_| Fault::Domain("image: metadata.json isn't valid"))?;
    let id = |name| {
        u32::deserialize(&metadata[name])
            .map_err(|_| Fault::Domain("image: metadata.json isn't valid"))
    };

    Ok((id("uid")?, id("gid")?))
}
