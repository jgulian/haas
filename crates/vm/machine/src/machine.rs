use std::any::Any;
use std::collections::BTreeMap;
use std::future::pending;
use std::path::Path;
use std::sync::{Arc, Mutex as StdMutex};

use rmpv::Value;
use tokio::sync::{Mutex, oneshot, watch};

use crate::checkpoint_requests::CheckpointRequests;
use crate::control::MachineStateHandle;
use crate::{
    Capability, CapabilityEvent, CapabilityMessage, Control, Coordinator, MachineSave,
    SessionInstance, VmStateChange,
};
use checkpoint_queue::CheckpointedReceiver;
use domain::network::GuestNetwork;
use domain::{Domain, DomainDrive, DriveError, Fault, PROGRAMS};
use file_store::FileStore;

/// Shared mutable state of a [`Machine`]: its VM and capabilities.
pub(crate) struct MachineState<D: Domain> {
    pub(crate) vm: D,
    pub(crate) capabilities: Vec<(&'static str, Arc<dyn Capability>)>,
    /// Saved state waiting for each capability to be added after
    /// [`Machine::restore`].
    pub(crate) saved_capabilities: Option<BTreeMap<String, Value>>,
    /// The capability that opened the guest's network.
    pub(crate) network_owner: Option<String>,
    pub(crate) outgoing_capability_messages_receiver:
        Option<CheckpointedReceiver<CapabilityMessage>>,
}

/// A VM and its capabilities. Dropping it cancels the capabilities' background
/// tasks ([`Control::spawn`]).
pub struct Machine<D: Domain> {
    pub(crate) state: Arc<MachineStateHandle<D>>,
}

impl<D: Domain> Drop for Machine<D> {
    fn drop(&mut self) {
        self.state.background_tasks.lock().unwrap().cancel();
    }
}

impl<D: Domain> Machine<D> {
    pub(crate) fn state(&self) -> &Arc<Mutex<MachineState<D>>> {
        &self.state.state
    }

    /// A created VM, not yet booted, that runs as `instance`.
    pub async fn create(
        instance: SessionInstance,
        specification: D::Specification,
        directory: &Path,
    ) -> Result<Machine<D>, Fault> {
        let mut vm = D::create(specification, directory).await?;
        let drive = vm.drive().expect("A created VM's drive is offline");
        create_programs_directory(drive)?;
        let (outgoing_capability_messages_sender, outgoing_capability_messages_receiver) =
            checkpoint_queue::channel();
        let state = MachineState {
            vm,
            capabilities: Vec::new(),
            saved_capabilities: None,
            network_owner: None,
            outgoing_capability_messages_receiver: Some(outgoing_capability_messages_receiver),
        };

        Ok(Machine {
            state: Arc::new(MachineStateHandle {
                instance,
                state: Arc::new(Mutex::new(state)),
                checkpoint_requests: watch::Sender::new(CheckpointRequests::default()),
                network: StdMutex::new(None),
                outgoing_capability_messages_sender: StdMutex::new(
                    outgoing_capability_messages_sender,
                ),
                background_tasks: StdMutex::default(),
            }),
        })
    }

    /// The VM restored from `save`, as [`Domain::restore`] does, that runs as
    /// `instance`.
    pub async fn restore(
        instance: SessionInstance,
        specification: D::Specification,
        save: &MachineSave<D::State>,
        remote_checkpoint_root: &str,
        file_store: &impl FileStore,
        directory: &Path,
    ) -> Result<Machine<D>, Fault> {
        let vm = D::restore(
            specification,
            &save.domain,
            remote_checkpoint_root,
            file_store,
            directory,
        )
        .await?;
        let network = vm.network().await;
        let (outgoing_capability_messages_sender, outgoing_capability_messages_receiver) =
            checkpoint_queue::open(
                save.outgoing_capability_messages.0.clone(),
                save.outgoing_capability_messages.1.clone(),
            );
        let state = MachineState {
            vm,
            capabilities: Vec::new(),
            saved_capabilities: Some(save.capabilities.clone()),
            network_owner: save.network_owner.clone(),
            outgoing_capability_messages_receiver: Some(outgoing_capability_messages_receiver),
        };

        Ok(Machine {
            state: Arc::new(MachineStateHandle {
                instance,
                state: Arc::new(Mutex::new(state)),
                checkpoint_requests: watch::Sender::new(save.checkpoint_requests.clone()),
                network: StdMutex::new(network),
                outgoing_capability_messages_sender: StdMutex::new(
                    outgoing_capability_messages_sender,
                ),
                background_tasks: StdMutex::default(),
            }),
        })
    }

    /// Registers capability `C` on this machine, loading it from `state` and
    /// preparing it on a created VM or loading its saved state on a
    /// restored VM. Each capability name may be added once. One that can't be
    /// prepared is kept too, as its background tasks may be using it.
    pub async fn add_capability<C: Capability>(&self, state: Value) -> Result<(), Fault> {
        let name = C::name();
        let saved = {
            let mut machine = self.state().lock().await;
            assert!(
                machine
                    .capabilities
                    .iter()
                    .all(|(existing, _)| *existing != name),
                "Capability {name:?} is added once"
            );
            machine.saved_capabilities.as_mut().map(|saved| {
                saved
                    .remove(name)
                    .unwrap_or_else(|| panic!("Restored machine has saved state for {name:?}"))
            })
        };

        let control = Control::new(&self.state, name);
        let (capability, prepared) = if let Some(saved) = saved {
            (C::load(saved, control), Ok(()))
        } else {
            let mut capability = C::load(state, control);
            let prepared = capability.on_prepare();
            (capability, prepared)
        };

        self.state()
            .lock()
            .await
            .capabilities
            .push((name, Arc::new(capability)));

        prepared
    }

    /// Boots the VM, as [`Domain::boot`] does, then starts the guest's side of
    /// each registered capability.
    pub async fn boot(&self) -> Result<(), Fault> {
        let capabilities = {
            let state = self.state().lock().await;
            state.vm.boot().await?;
            *self.state.network.lock().unwrap() = state.vm.network().await;

            state.capabilities.clone()
        };

        for (_, capability) in capabilities {
            capability.on_boot().await?;
        }

        Ok(())
    }

    /// Takes out the checkpoint requests that the checkpoint being taken answers
    /// ([`CheckpointRequests::answer`]), and gives the change it's to make to
    /// the VM for them.
    pub fn answer_checkpoint_requests(&self) -> VmStateChange {
        let mut change = VmStateChange::None;
        self.state
            .checkpoint_requests
            .send_modify(|requests| change = requests.answer());

        change
    }

    /// Checkpoints the outgoing capability messages, then pauses the VM, as
    /// [`Domain::checkpoint_and_pause`] does.
    pub async fn checkpoint_and_pause(
        &self,
        remote_checkpoint_root: &str,
        file_store: &impl FileStore,
    ) -> Result<MachineSave<D::State>, Fault> {
        let mut state = self.state().lock().await;
        let outgoing_capability_messages = (
            self.state
                .outgoing_capability_messages_sender
                .lock()
                .unwrap()
                .checkpoint(),
            state
                .outgoing_capability_messages_receiver
                .as_mut()
                .expect("Machine is not running during checkpoint")
                .checkpoint(),
        );
        let domain = state
            .vm
            .checkpoint_and_pause(remote_checkpoint_root, file_store)
            .await?;
        let capabilities = state
            .capabilities
            .iter()
            .map(|(name, capability)| ((*name).to_owned(), capability.save()))
            .collect();

        Ok(MachineSave {
            domain,
            capabilities,
            network_owner: state.network_owner.clone(),
            outgoing_capability_messages,
            checkpoint_requests: self.state.checkpoint_requests.borrow().clone(),
        })
    }

    /// Resumes the VM after all saved capabilities have been added.
    pub async fn resume(&self) -> Result<(), Fault> {
        let mut state = self.state().lock().await;
        if let Some(remaining) = state.saved_capabilities.take() {
            assert!(
                remaining.is_empty(),
                "All saved capabilities are added before resuming: {:?}",
                remaining.keys().collect::<Vec<_>>()
            );
        }

        state.vm.resume().await
    }

    /// Tells each capability about `event`, through [`Capability::on_event`], one
    /// after the other. A [`CapabilityEvent::CheckpointPreStateChange`] is only
    /// for a running VM, so they aren't told while it's off.
    pub async fn on_event(&self, event: CapabilityEvent) -> Result<(), Fault> {
        let capabilities = self.state().lock().await.capabilities.clone();
        let vm_on = self.state.network.lock().unwrap().is_some();
        let hooks = async {
            for (_, capability) in capabilities {
                capability.on_event(event).await?;
            }

            Ok(())
        };

        match event {
            CapabilityEvent::CheckpointPreStateChange if vm_on => {
                self.dispatch_packets_during(hooks).await
            }
            CapabilityEvent::CheckpointPreStateChange => Ok(()),
            CapabilityEvent::CheckpointPostStateChange | CapabilityEvent::CheckpointComplete(_) => {
                hooks.await
            }
        }
    }

    pub async fn get_capability<C: Capability>(&self) -> Option<Arc<C>> {
        let state = self.state().lock().await;

        state.capabilities.iter().find_map(|(_, capability)| {
            let capability: Arc<dyn Any + Send + Sync> = capability.clone();
            capability.downcast().ok()
        })
    }

    /// Returns a [`Control`] handle scoped to capability `C` on this machine.
    #[cfg(feature = "testing")]
    pub fn control<C: Capability>(&self) -> Control {
        Control::new(&self.state, C::name())
    }

    /// Dispatches the guest's packets and capability messages, and tells
    /// `coordinator` of the first checkpoint request that's waiting, until
    /// `stop` fires or a fault occurs. A message is taken only to be
    /// dispatched, so one it hasn't got to when it stops isn't lost.
    pub async fn run(
        &self,
        mut stop: oneshot::Receiver<()>,
        coordinator: &mut impl Coordinator,
    ) -> Result<(), Fault> {
        let id = self.state.instance.id;
        let (mut outgoing_capability_messages_receiver, network) = {
            let mut state = self.state().lock().await;
            (
                state
                    .outgoing_capability_messages_receiver
                    .take()
                    .expect("Machine isn't already running"),
                // A card no capability opened is never read.
                state
                    .network_owner
                    .as_ref()
                    .and_then(|_| self.state.network.lock().unwrap().clone()),
            )
        };

        let result = loop {
            tokio::select! {
                _ = &mut stop => break Ok(()),
                packets = next_packets(network.as_deref()) => {
                    for packet in packets {
                        self.dispatch_packet(packet).await;
                    }
                }
                frozen = self.untold_checkpoint_request() => {
                    coordinator.request_checkpoint(frozen);
                    self.state
                        .checkpoint_requests
                        .send_modify(CheckpointRequests::mark_told);
                }
                Some(message) = outgoing_capability_messages_receiver.receive() => {
                    if message.to.machine == id {
                        if let Err(fault) = self.dispatch_capability_message(message).await {
                            break Err(fault);
                        }
                    } else {
                        coordinator.send(message);
                    }
                }
                message = coordinator.receive() => {
                    if let Err(fault) = self.dispatch_capability_message(message).await {
                        break Err(fault);
                    }
                }
            }
        };

        self.state()
            .lock()
            .await
            .outgoing_capability_messages_receiver = Some(outgoing_capability_messages_receiver);

        result
    }

    /// Waits for a checkpoint request the coordinator wasn't told of, and gives
    /// whether it's to be frozen.
    async fn untold_checkpoint_request(&self) -> bool {
        self.state
            .checkpoint_requests
            .subscribe()
            .wait_for(|requests| requests.untold().is_some())
            .await
            .expect("The machine outlives its run")
            .untold()
            .expect("The wait is for one")
            .frozen
    }

    /// Gives the packets the guest sends to the network's owner until `hooks`
    /// are done. What else [`Machine::run`] takes, like capability messages and
    /// checkpoint requests, waits for the next run.
    async fn dispatch_packets_during(
        &self,
        hooks: impl Future<Output = Result<(), Fault>>,
    ) -> Result<(), Fault> {
        // A card no capability opened is never read.
        let network = self
            .state()
            .lock()
            .await
            .network_owner
            .as_ref()
            .and_then(|_| self.state.network.lock().unwrap().clone());
        tokio::pin!(hooks);

        loop {
            tokio::select! {
                result = &mut hooks => return result,
                packets = next_packets(network.as_deref()) => {
                    for packet in packets {
                        self.dispatch_packet(packet).await;
                    }
                }
            }
        }
    }

    /// Gives `packet` to the capability that opened the network.
    async fn dispatch_packet(&self, packet: Vec<u8>) {
        let capability = {
            let state = self.state().lock().await;
            let owner = state
                .network_owner
                .as_ref()
                .expect("Only a card a capability opened is read");
            state
                .capabilities
                .iter()
                .find(|(name, _)| *name == owner)
                .expect("The network's owner is a registered capability")
                .1
                .clone()
        };

        capability.on_packet(packet).await;
    }

    async fn dispatch_capability_message(&self, message: CapabilityMessage) -> Result<(), Fault> {
        let capability = {
            let state = self.state().lock().await;
            state
                .capabilities
                .iter()
                .find(|(name, _)| *name == message.to.name)
                .map(|(_, capability)| capability.clone())
                .expect("Capability message targets a registered capability")
        };

        capability
            .on_capability_message(message.from, message.value)
            .await
    }

    /// Stops the VM, as [`Domain::shutdown`] does.
    pub async fn shutdown(&self, forceful: bool) -> Result<(), Fault> {
        let state = self.state().lock().await;
        state.vm.shutdown(forceful).await?;
        *self.state.network.lock().unwrap() = None;

        Ok(())
    }
}

/// The next packets the guest sends on `network`, or never without one.
async fn next_packets(network: Option<&GuestNetwork>) -> Vec<Vec<u8>> {
    match network {
        Some(network) => network.read().await,
        None => pending().await,
    }
}

/// Creates [`PROGRAMS`] on `drive`, failing only on a full disk.
fn create_programs_directory(drive: &mut dyn DomainDrive) -> Result<(), Fault> {
    drive
        .create_directory(Path::new(PROGRAMS))
        .map_err(|error| match error {
            DriveError::NoSpace => Fault::Guest("Archive: It leaves no room for haas's files"),
            error => panic!("Creating the programs directory only fails on a full disk: {error:?}"),
        })
}
