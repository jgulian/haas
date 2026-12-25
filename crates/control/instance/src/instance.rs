use std::fs;
use std::mem;
use std::os::unix;
use std::path::{self, Path, PathBuf};
#[cfg(feature = "testing")]
use std::sync::Arc;

use rmpv::Value;
use tempfile::{TempDir, TempPath};
use tokio::sync::oneshot;

use crate::state::{InstanceSave, MachineCheckpoint};
use crate::{InstanceState, LifecycleState};
use codex::app_server::{AppServer, CodexModelTranslator};
use codex::exec_server::ExecServer;
use coordinator::InstanceHandle;
use disk::Drive;
use domain::{Domain, Fault, IMAGE_GUEST_FILES, IMAGE_KERNEL, IMAGE_ROOTFS};
use file_store::FileStore;
use firecracker::{FirecrackerSpecification, FirecrackerVm};
use harness::{HarnessCapability, OpenResponsesTranslator, WORKSPACE};
use instance_config::{CapabilitiesConfig, DiskUpload, InstanceConfig, VmConfig};
#[cfg(feature = "testing")]
use machine::{Capability, Control, TestingCapability};
use machine::{CapabilityEvent, Machine, MachineSave, SessionInstance, VmStateChange};
use network_relay::NetworkRelay;
use qemu::{QemuSpecification, QemuVm};

enum InstanceMachine {
    Qemu(Machine<QemuVm>),
    Firecracker(Machine<FirecrackerVm>),
}

/// A managed VM instance: its [`Machine`], working directory, and
/// [`InstanceState`].
pub struct Instance {
    machine: InstanceMachine,
    _directory: TempDir,
    state: InstanceState,
}

impl Instance {
    /// Creates `instance` for `config` with all configured capabilities
    /// prepared, starting in [`LifecycleState::Shutdown`], its disk made with
    /// its VM's upload, if it has one, by [`image_directory`].
    pub async fn create(
        instance: SessionInstance,
        config: InstanceConfig,
        file_store: &impl FileStore,
    ) -> Result<Instance, Fault> {
        let directory = tempfile::tempdir().expect("A temporary directory can be made");
        let (VmConfig::Qemu { image, upload, .. } | VmConfig::Firecracker { image, upload, .. }) =
            &config.vm;
        let (image, rootfs) = image_directory(image, *upload, file_store, directory.path()).await?;

        let machine = match &config.vm {
            VmConfig::Qemu { resources, .. } => {
                let specification = QemuSpecification::new(image, *resources);
                let machine =
                    Machine::<QemuVm>::create(instance, specification, directory.path()).await?;
                add_capabilities(&machine, &config.capabilities).await?;

                InstanceMachine::Qemu(machine)
            }
            VmConfig::Firecracker { resources, .. } => {
                let specification = FirecrackerSpecification::new(image, *resources);
                let machine =
                    Machine::<FirecrackerVm>::create(instance, specification, directory.path())
                        .await?;
                add_capabilities(&machine, &config.capabilities).await?;

                InstanceMachine::Firecracker(machine)
            }
        };
        drop(rootfs);

        Ok(Instance {
            machine,
            _directory: directory,
            state: InstanceState::new(config),
        })
    }

    /// Restores `instance` from `remote_checkpoint_root` in `file_store`,
    /// verifying that the saved [`InstanceConfig`] matches `config`.
    pub async fn restore(
        instance: SessionInstance,
        config: InstanceConfig,
        remote_checkpoint_root: &str,
        file_store: &impl FileStore,
    ) -> Result<Instance, Fault> {
        let saved = InstanceSave::fetch(remote_checkpoint_root, file_store).await?;
        assert_eq!(
            saved.state.config, config,
            "Restored instance config matches saved config"
        );
        let directory = tempfile::tempdir().expect("A temporary directory can be made");
        let machine = match (&config.vm, &saved.machine) {
            (
                VmConfig::Qemu {
                    image, resources, ..
                },
                MachineCheckpoint::Qemu(machine_save),
            ) => {
                let specification = QemuSpecification::new(image.clone(), *resources);
                let machine = Machine::<QemuVm>::restore(
                    instance,
                    specification,
                    machine_save,
                    remote_checkpoint_root,
                    file_store,
                    directory.path(),
                )
                .await?;
                add_capabilities(&machine, &config.capabilities).await?;

                InstanceMachine::Qemu(machine)
            }
            (
                VmConfig::Firecracker {
                    image, resources, ..
                },
                MachineCheckpoint::Firecracker(machine_save),
            ) => {
                let specification = FirecrackerSpecification::new(image.clone(), *resources);
                let machine = Machine::<FirecrackerVm>::restore(
                    instance,
                    specification,
                    machine_save,
                    remote_checkpoint_root,
                    file_store,
                    directory.path(),
                )
                .await?;
                add_capabilities(&machine, &config.capabilities).await?;

                InstanceMachine::Firecracker(machine)
            }
            _ => panic!("Saved machine backend matches saved instance config"),
        };

        Ok(Instance {
            machine,
            _directory: directory,
            state: saved.state,
        })
    }

    /// Resumes the machine and drives [`Machine::run`] alongside the
    /// coordinator's `handle` until `stop` fires or a fault occurs.
    /// `checkpoint` is the committed checkpoint the run follows, if there
    /// is one.
    pub async fn run(
        &mut self,
        handle: &InstanceHandle,
        checkpoint: Option<i64>,
        stop: oneshot::Receiver<()>,
    ) -> Result<(), Fault> {
        match &self.machine {
            InstanceMachine::Qemu(machine) => {
                run_machine(
                    machine,
                    handle,
                    self.state.lifecycle,
                    &mut self.state.requested_lifecycle,
                    checkpoint,
                    stop,
                )
                .await
            }
            InstanceMachine::Firecracker(machine) => {
                run_machine(
                    machine,
                    handle,
                    self.state.lifecycle,
                    &mut self.state.requested_lifecycle,
                    checkpoint,
                    stop,
                )
                .await
            }
        }
    }

    /// Applies any pending [`InstanceState::requested_lifecycle`] transition,
    /// checkpoints and pauses the machine ([`checkpoint_machine`]), then saves
    /// [`InstanceSave`] to `file_store`.
    pub async fn checkpoint_and_pause(
        &mut self,
        remote_checkpoint_root: &str,
        file_store: &impl FileStore,
    ) -> Result<(), Fault> {
        let machine = match &self.machine {
            InstanceMachine::Qemu(machine) => MachineCheckpoint::Qemu(
                checkpoint_machine(machine, &mut self.state, remote_checkpoint_root, file_store)
                    .await?,
            ),
            InstanceMachine::Firecracker(machine) => MachineCheckpoint::Firecracker(
                checkpoint_machine(machine, &mut self.state, remote_checkpoint_root, file_store)
                    .await?,
            ),
        };
        let save = InstanceSave {
            state: self.state.clone(),
            machine,
        };
        save.put(remote_checkpoint_root, file_store).await
    }

    /// Returns the registered capability of type `C`, if present on this
    /// instance.
    #[cfg(feature = "testing")]
    pub async fn get_capability<C: Capability>(&self) -> Option<Arc<C>> {
        match &self.machine {
            InstanceMachine::Qemu(machine) => machine.get_capability::<C>().await,
            InstanceMachine::Firecracker(machine) => machine.get_capability::<C>().await,
        }
    }

    /// Returns a [`Control`] handle scoped to capability `C` on this instance.
    #[cfg(feature = "testing")]
    pub fn control<C: Capability>(&self) -> Control {
        match &self.machine {
            InstanceMachine::Qemu(machine) => machine.control::<C>(),
            InstanceMachine::Firecracker(machine) => machine.control::<C>(),
        }
    }
}

/// The image directory a VM is created from: `image`, or with an `upload`,
/// the new `directory/image` holding `image`'s kernel and a root disk made with
/// the upload, which is fetched from `file_store` into `directory`: the files
/// of a workspace archive in [`WORKSPACE`] on a copy of `image`'s root disk
/// ([`Drive::unpack_archive`]), or an OCI image's root
/// ([`disk::build_oci_root`]). The root disk is only for creating the VM, and
/// is removed when the path given with the directory is dropped. An upload
/// that isn't in `file_store` any more is a fault.
async fn image_directory(
    image: &Path,
    upload: Option<DiskUpload>,
    file_store: &impl FileStore,
    directory: &Path,
) -> Result<(PathBuf, Option<TempPath>), Fault> {
    let Some(upload) = upload else {
        return Ok((image.to_owned(), None));
    };
    let fetched = TempPath::try_from_path(directory.join("upload"))
        .expect("The upload is in the instance directory");
    upload
        .id()
        .fetch(file_store, &fetched)
        .await
        .map_err(|_| Fault::Domain("File store: Upload missing or unavailable"))?;
    let built = directory.join("image");
    fs::create_dir(&built).expect("The built image's directory can be made");
    let kernel =
        path::absolute(image.join(IMAGE_KERNEL)).expect("The kernel's path can be made absolute");
    unix::fs::symlink(kernel, built.join(IMAGE_KERNEL)).expect("The kernel can be linked");
    let rootfs = TempPath::try_from_path(built.join(IMAGE_ROOTFS))
        .expect("The root disk is in the instance directory");

    let image = image.to_owned();
    let rootfs_path = rootfs.to_path_buf();
    tokio::task::spawn_blocking(move || match upload {
        DiskUpload::WorkspaceArchive(_) => {
            disk::copy_file(&image.join(IMAGE_ROOTFS), &rootfs_path)?;
            Drive::new(rootfs_path).unpack_archive(&fetched, Path::new(WORKSPACE))
        }
        DiskUpload::OciImage(_) => {
            disk::build_oci_root(&fetched, &image.join(IMAGE_GUEST_FILES), &rootfs_path)
        }
    })
    .await
    .expect("Making a root disk doesn't panic")?;

    Ok((built, Some(rootfs)))
}

/// Makes the state change `state` has requested to `machine`, telling its
/// capabilities before and after it, then checkpoints and pauses `machine`
/// ([`Machine::checkpoint_and_pause`]).
async fn checkpoint_machine<D: Domain>(
    machine: &Machine<D>,
    state: &mut InstanceState,
    remote_checkpoint_root: &str,
    file_store: &impl FileStore,
) -> Result<MachineSave<D::State>, Fault> {
    machine
        .on_event(CapabilityEvent::CheckpointPreStateChange)
        .await?;

    let requested = mem::replace(&mut state.requested_lifecycle, VmStateChange::None);
    apply_state_change(machine, &mut state.lifecycle, requested).await?;
    machine
        .on_event(CapabilityEvent::CheckpointPostStateChange)
        .await?;

    machine
        .checkpoint_and_pause(remote_checkpoint_root, file_store)
        .await
}

/// Applies `change` to `machine` and updates `lifecycle` accordingly.
async fn apply_state_change<D: Domain>(
    machine: &Machine<D>,
    lifecycle: &mut LifecycleState,
    change: VmStateChange,
) -> Result<(), Fault> {
    match change {
        VmStateChange::None => {}
        VmStateChange::Boot => {
            machine.boot().await?;
            *lifecycle = LifecycleState::Booted;
        }
        VmStateChange::Shutdown => {
            machine.shutdown(false).await?;
            *lifecycle = LifecycleState::Shutdown;
        }
        VmStateChange::ForceShutdown => {
            machine.shutdown(true).await?;
            *lifecycle = LifecycleState::Shutdown;
        }
    }

    Ok(())
}

/// Tells `machine`'s capabilities that `checkpoint` is complete
/// ([`CapabilityEvent::CheckpointComplete`]), when the run follows one. Then
/// resumes `machine` when `lifecycle` is [`LifecycleState::Booted`] and bridges
/// [`Machine::run`] with `handle` until `stop` fires.
async fn run_machine<D: Domain>(
    machine: &Machine<D>,
    handle: &InstanceHandle,
    lifecycle: LifecycleState,
    requested_lifecycle: &mut VmStateChange,
    checkpoint: Option<i64>,
    mut stop: oneshot::Receiver<()>,
) -> Result<(), Fault> {
    if let Some(checkpoint) = checkpoint {
        machine
            .on_event(CapabilityEvent::CheckpointComplete(checkpoint))
            .await?;
    }

    if lifecycle == LifecycleState::Booted {
        machine.resume().await?;
    }

    let (capability_out_sender, mut capability_out_receiver) = checkpoint_queue::channel();
    let (mut capability_in_sender, capability_in_receiver) = checkpoint_queue::channel();
    let (stop_machine, stop_machine_receiver) = oneshot::channel();
    let (stop_receive, mut stop_receive_receiver) = oneshot::channel();
    let (machine_checkpoint_requests, mut machine_checkpoint_requests_receiver) =
        oneshot::channel();
    let mut listening_for_checkpoint = true;
    let mut receiving = true;

    let machine_running = machine.run(
        stop_machine_receiver,
        machine_checkpoint_requests,
        capability_out_sender,
        capability_in_receiver,
    );
    tokio::pin!(machine_running);

    loop {
        tokio::select! {
            _ = &mut stop => {
                let _ = stop_receive.send(());
                let _ = stop_machine.send(());
                break machine_running.await;
            }
            result = &mut machine_running => {
                let _ = stop_receive.send(());
                break result;
            }
            request = &mut machine_checkpoint_requests_receiver, if listening_for_checkpoint => {
                if let Ok(request) = request {
                    *requested_lifecycle = request.state_change;
                    handle.request_checkpoint(request.frozen, None);
                }
                listening_for_checkpoint = false;
            }
            Some(message) = capability_out_receiver.receive() => {
                handle.send(message);
            }
            message = handle.receive(&mut stop_receive_receiver), if receiving => {
                match message {
                    Some(message) => capability_in_sender.send(message),
                    None => receiving = false,
                }
            }
        }
    }
}

/// Loads and registers the network relay, which every instance has, so every
/// instance is on its session's network, and every capability enabled in
/// `capabilities` on `machine`.
async fn add_capabilities<D: Domain>(
    machine: &Machine<D>,
    capabilities: &CapabilitiesConfig,
) -> Result<(), Fault> {
    machine
        .add_capability::<NetworkRelay>(capabilities.network_relay.clone().into())
        .await?;
    if let Some(config) = &capabilities.harness {
        if capabilities.codex_app_server.is_some() {
            machine
                .add_capability::<HarnessCapability<CodexModelTranslator>>(config.clone().into())
                .await?;
        } else {
            machine
                .add_capability::<HarnessCapability<OpenResponsesTranslator>>(config.clone().into())
                .await?;
        }
    }
    if let Some(config) = &capabilities.codex_app_server {
        machine
            .add_capability::<AppServer>(config.clone().into())
            .await?;
    }
    if capabilities.codex_exec_server {
        machine.add_capability::<ExecServer>(Value::Nil).await?;
    }
    #[cfg(feature = "testing")]
    if let Some(config) = &capabilities.testing {
        machine
            .add_capability::<TestingCapability>(config.clone().into())
            .await?;
    }

    Ok(())
}
