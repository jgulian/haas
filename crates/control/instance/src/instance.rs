#[cfg(feature = "testing")]
use std::sync::Arc;
use std::time::SystemTime;

use tempfile::TempDir;
use tokio::sync::oneshot;

use crate::state::{InstanceSave, MachineCheckpoint};
use crate::{InstanceState, LifecycleState};
use codex::app_server::{AppServer, CodexModelTranslator};
use codex::exec_server::ExecServer;
use coordinator::InstanceHandle;
use domain::{Domain, Fault};
use file_store::FileStore;
use firecracker::{FirecrackerSpecification, FirecrackerVm};
use guest_tools::{GuestTools, GuestToolsConfig};
use harness::{HarnessCapability, OpenResponsesTranslator};
use instance_config::{CapabilitiesConfig, InstanceConfig, VmConfig};
#[cfg(feature = "testing")]
use machine::{Capability, Control, TestingCapability};
use machine::{Machine, VmStateChange};
use network_relay::NetworkRelay;
use qemu::{QemuSpecification, QemuVm};

enum InstanceMachine {
    Qemu(Machine<QemuVm>),
    Firecracker(Machine<FirecrackerVm>),
}

/// A managed VM instance: its [`Machine`], coordinator [`InstanceHandle`],
/// working directory, and [`InstanceState`].
pub struct Instance {
    machine: InstanceMachine,
    /// The coordinator's end of this instance, which the instance's task in
    /// [`crate::manage`] also answers the coordinator's commands through.
    pub(crate) handle: InstanceHandle,
    _directory: TempDir,
    state: InstanceState,
}

impl Instance {
    /// Creates an instance for `config` with all configured capabilities
    /// prepared, starting in [`LifecycleState::Shutdown`].
    pub async fn create(
        id: usize,
        config: InstanceConfig,
        handle: InstanceHandle,
    ) -> Result<Instance, Fault> {
        let directory = tempfile::tempdir().expect("A temporary directory can be made");
        let machine = match &config.vm {
            VmConfig::Qemu { image, resources } => {
                let specification = QemuSpecification::new(image.clone(), *resources);
                let machine =
                    Machine::<QemuVm>::create(id, specification, directory.path()).await?;
                add_capabilities(&machine, &config.capabilities).await?;

                InstanceMachine::Qemu(machine)
            }
            VmConfig::Firecracker { image } => {
                let specification = FirecrackerSpecification::new(image.clone());
                let machine =
                    Machine::<FirecrackerVm>::create(id, specification, directory.path()).await?;
                add_capabilities(&machine, &config.capabilities).await?;

                InstanceMachine::Firecracker(machine)
            }
        };

        Ok(Instance {
            machine,
            handle,
            _directory: directory,
            state: InstanceState::new(config),
        })
    }

    /// Restores an instance from `remote_checkpoint_root` in `file_store`,
    /// verifying that the saved [`InstanceConfig`] matches `config`.
    pub async fn restore(
        id: usize,
        config: InstanceConfig,
        handle: InstanceHandle,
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
            (VmConfig::Qemu { image, resources }, MachineCheckpoint::Qemu(machine_save)) => {
                let specification = QemuSpecification::new(image.clone(), *resources);
                let machine = Machine::<QemuVm>::restore(
                    id,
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
            (VmConfig::Firecracker { image }, MachineCheckpoint::Firecracker(machine_save)) => {
                let specification = FirecrackerSpecification::new(image.clone());
                let machine = Machine::<FirecrackerVm>::restore(
                    id,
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
            handle,
            _directory: directory,
            state: saved.state,
        })
    }

    /// Resumes the machine and drives [`Machine::run`] alongside the
    /// coordinator [`InstanceHandle`] until `stop` fires or a fault occurs.
    /// `checkpoint` is the committed checkpoint the run follows, if there
    /// is one.
    pub async fn run(
        &mut self,
        resume_at: SystemTime,
        checkpoint: Option<i64>,
        stop: oneshot::Receiver<()>,
    ) -> Result<(), Fault> {
        match &self.machine {
            InstanceMachine::Qemu(machine) => {
                run_machine(
                    machine,
                    &self.handle,
                    self.state.lifecycle,
                    &mut self.state.requested_lifecycle,
                    resume_at,
                    checkpoint,
                    stop,
                )
                .await
            }
            InstanceMachine::Firecracker(machine) => {
                run_machine(
                    machine,
                    &self.handle,
                    self.state.lifecycle,
                    &mut self.state.requested_lifecycle,
                    resume_at,
                    checkpoint,
                    stop,
                )
                .await
            }
        }
    }

    /// Applies any pending [`InstanceState::requested_lifecycle`] transition,
    /// checkpoints and pauses the machine, saves [`InstanceSave`] to
    /// `file_store`, and returns when it paused.
    pub async fn checkpoint_and_pause(
        &mut self,
        remote_checkpoint_root: &str,
        file_store: &impl FileStore,
    ) -> Result<SystemTime, Fault> {
        let requested = std::mem::replace(&mut self.state.requested_lifecycle, VmStateChange::None);
        let machine = match &self.machine {
            InstanceMachine::Qemu(machine) => {
                apply_state_change(machine, &mut self.state.lifecycle, requested).await?;
                MachineCheckpoint::Qemu(
                    machine
                        .checkpoint_and_pause(remote_checkpoint_root, file_store)
                        .await?,
                )
            }
            InstanceMachine::Firecracker(machine) => {
                apply_state_change(machine, &mut self.state.lifecycle, requested).await?;
                MachineCheckpoint::Firecracker(
                    machine
                        .checkpoint_and_pause(remote_checkpoint_root, file_store)
                        .await?,
                )
            }
        };
        let paused_at = machine.system_time();
        let save = InstanceSave {
            state: self.state.clone(),
            machine,
        };
        save.put(remote_checkpoint_root, file_store).await?;

        Ok(paused_at)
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

/// Applies `change` to `machine` and updates `lifecycle` accordingly.
async fn apply_state_change<D: Domain>(
    machine: &Machine<D>,
    lifecycle: &mut LifecycleState,
    change: VmStateChange,
) -> Result<(), Fault> {
    match change {
        VmStateChange::None => {}
        VmStateChange::Boot => {
            machine.boot(SystemTime::now()).await?;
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

/// Tells `machine`'s capabilities that `checkpoint` is complete, as
/// [`Machine::checkpoint_complete`] does, when the run follows one. Then
/// resumes `machine` when `lifecycle` is [`LifecycleState::Booted`] and bridges
/// [`Machine::run`] with `handle` until `stop` fires.
async fn run_machine<D: Domain>(
    machine: &Machine<D>,
    handle: &InstanceHandle,
    lifecycle: LifecycleState,
    requested_lifecycle: &mut VmStateChange,
    resume_at: SystemTime,
    checkpoint: Option<i64>,
    mut stop: oneshot::Receiver<()>,
) -> Result<(), Fault> {
    if let Some(checkpoint) = checkpoint {
        machine.checkpoint_complete(checkpoint).await;
    }

    if lifecycle == LifecycleState::Booted {
        machine.resume(resume_at).await?;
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

/// Loads and registers guest tools, which every instance has, and every
/// capability enabled in `capabilities` on `machine`.
async fn add_capabilities<D: Domain>(
    machine: &Machine<D>,
    capabilities: &CapabilitiesConfig,
) -> Result<(), Fault> {
    machine
        .add_capability::<GuestTools>(GuestToolsConfig.into())
        .await?;
    if let Some(config) = &capabilities.network_relay {
        machine
            .add_capability::<NetworkRelay>(config.clone().into())
            .await?;
    }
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
    if let Some(config) = &capabilities.codex_exec_server {
        machine
            .add_capability::<ExecServer>(config.clone().into())
            .await?;
    }
    #[cfg(feature = "testing")]
    if let Some(config) = &capabilities.testing {
        machine
            .add_capability::<TestingCapability>(config.clone().into())
            .await?;
    }

    Ok(())
}
