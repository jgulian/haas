use std::any::Any;
use std::collections::BTreeMap;
use std::future::pending;
use std::path::Path;
use std::sync::{Arc, Mutex as StdMutex};

use rmpv::Value;
use tokio::sync::{Mutex, mpsc, oneshot};

use crate::control::MachineStateHandle;
use crate::{
    Capability, CapabilityEvent, CapabilityMessage, CheckpointRequest, Control, MachineSave,
    SessionInstance,
};
use channel::Channel;
use checkpoint_queue::{CheckpointedReceiver, CheckpointedSender};
use domain::network::GuestNetwork;
use domain::{Domain, DomainDrive, DriveError, Fault, PROGRAMS};
use file_store::FileStore;
use stream::Stream;

/// Shared mutable state of a [`Machine`]: its VM, capabilities, and channel.
pub(crate) struct MachineState<D: Domain> {
    pub(crate) vm: D,
    pub(crate) capabilities: Vec<(&'static str, Arc<dyn Capability>)>,
    /// Saved state waiting for each capability to be added after
    /// [`Machine::restore`].
    pub(crate) saved_capabilities: Option<BTreeMap<String, Value>>,
    pub(crate) channel: Option<Channel>,
    pub(crate) streams: Option<mpsc::Receiver<Stream>>,
    pub(crate) from_guest: Option<CheckpointedReceiver<(String, Value)>>,
    pub(crate) channel_owners: BTreeMap<String, String>,
    /// The capability that opened the guest's network.
    pub(crate) network_owner: Option<String>,
    pub(crate) checkpoint_requests_receiver: Option<mpsc::UnboundedReceiver<CheckpointRequest>>,
    pub(crate) outgoing_capability_messages_receiver:
        Option<CheckpointedReceiver<CapabilityMessage>>,
}

/// A VM, its capabilities, and its channel.
pub struct Machine<D: Domain> {
    pub(crate) state: Arc<MachineStateHandle<D>>,
}

impl<D: Domain> Machine<D> {
    pub(crate) fn state(&self) -> &Arc<Mutex<MachineState<D>>> {
        &self.state.state
    }

    /// A created VM, not yet booted, with its channel set up on the drive,
    /// that runs as `instance`.
    pub async fn create(
        instance: SessionInstance,
        specification: D::Specification,
        directory: &Path,
    ) -> Result<Machine<D>, Fault> {
        let mut vm = D::create(specification, directory).await?;
        let drive = vm.drive().expect("A created VM's drive is offline");
        create_programs_directory(drive)?;
        channel::on_prepare(drive)?;
        let (channel, to_guest, from_guest) = Channel::new(None);
        let (checkpoint_requests_sender, checkpoint_requests_receiver) = mpsc::unbounded_channel();
        let (outgoing_capability_messages_sender, outgoing_capability_messages_receiver) =
            checkpoint_queue::channel();
        let state = MachineState {
            vm,
            capabilities: Vec::new(),
            saved_capabilities: None,
            channel: Some(channel),
            streams: None,
            from_guest: Some(from_guest),
            channel_owners: BTreeMap::new(),
            network_owner: None,
            checkpoint_requests_receiver: Some(checkpoint_requests_receiver),
            outgoing_capability_messages_receiver: Some(outgoing_capability_messages_receiver),
        };

        Ok(Machine {
            state: Arc::new(MachineStateHandle {
                instance,
                state: Arc::new(Mutex::new(state)),
                checkpoint_requests_sender,
                to_guest: StdMutex::new(to_guest),
                network: StdMutex::new(None),
                outgoing_capability_messages_sender: StdMutex::new(
                    outgoing_capability_messages_sender,
                ),
            }),
        })
    }

    /// The VM restored from `save`, as [`Domain::restore`] does, with its
    /// channel as it was saved, that runs as `instance`.
    pub async fn restore(
        instance: SessionInstance,
        specification: D::Specification,
        save: &MachineSave<D::State>,
        remote_checkpoint_root: &str,
        file_store: &impl FileStore,
        directory: &Path,
    ) -> Result<Machine<D>, Fault> {
        let (vm, streams) = D::restore(
            specification,
            &save.domain,
            remote_checkpoint_root,
            file_store,
            directory,
        )
        .await?;
        // Only a VM restored running, which connects streams, has a card to
        // connect to.
        let network = match streams {
            Some(_) => Some(vm.network().await),
            None => None,
        };
        let (channel, to_guest, from_guest) = Channel::new(Some(save.channels.clone()));
        let (checkpoint_requests_sender, checkpoint_requests_receiver) = mpsc::unbounded_channel();
        let (outgoing_capability_messages_sender, outgoing_capability_messages_receiver) =
            checkpoint_queue::open(
                save.outgoing_capability_messages.0.clone(),
                save.outgoing_capability_messages.1.clone(),
            );
        let state = MachineState {
            vm,
            capabilities: Vec::new(),
            saved_capabilities: Some(save.capabilities.clone()),
            channel: Some(channel),
            streams,
            from_guest: Some(from_guest),
            channel_owners: save.channel_owners.clone(),
            network_owner: save.network_owner.clone(),
            checkpoint_requests_receiver: Some(checkpoint_requests_receiver),
            outgoing_capability_messages_receiver: Some(outgoing_capability_messages_receiver),
        };

        Ok(Machine {
            state: Arc::new(MachineStateHandle {
                instance,
                state: Arc::new(Mutex::new(state)),
                checkpoint_requests_sender,
                to_guest: StdMutex::new(to_guest),
                network: StdMutex::new(network),
                outgoing_capability_messages_sender: StdMutex::new(
                    outgoing_capability_messages_sender,
                ),
            }),
        })
    }

    /// Registers capability `C` on this machine, loading it from `state` and
    /// preparing it on a created VM or loading its saved state on a
    /// restored VM. Each capability name may be added once.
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
        let capability = if let Some(saved) = saved {
            C::load(saved, control)
        } else {
            let mut capability = C::load(state, control);
            capability.on_prepare()?;
            capability
        };

        self.state()
            .lock()
            .await
            .capabilities
            .push((name, Arc::new(capability)));

        Ok(())
    }

    /// Boots the VM, as [`Domain::boot`] does, then starts the guest's side of
    /// the channel and each registered capability.
    pub async fn boot(&self) -> Result<(), Fault> {
        let capabilities = {
            let mut state = self.state().lock().await;
            let streams = state.vm.boot().await?;
            state.streams = Some(streams);
            *self.state.network.lock().unwrap() = Some(state.vm.network().await);
            let shell = state.vm.shell().await;
            let mut shell = shell.lock().await;
            channel::on_boot(&mut *shell).await?;

            state.capabilities.clone()
        };

        for (_, capability) in capabilities {
            capability.on_boot().await?;
        }

        Ok(())
    }

    /// Checkpoints the channel and outgoing capability messages, then pauses
    /// the VM, as [`Domain::checkpoint_and_pause`] does.
    pub async fn checkpoint_and_pause(
        &self,
        remote_checkpoint_root: &str,
        file_store: &impl FileStore,
    ) -> Result<MachineSave<D::State>, Fault> {
        let mut state = self.state().lock().await;
        let channels = state
            .channel
            .as_mut()
            .expect("Machine is not running during checkpoint")
            .checkpoint()?;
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
        let channel_owners = state.channel_owners.clone();

        Ok(MachineSave {
            domain,
            capabilities,
            channel_owners,
            network_owner: state.network_owner.clone(),
            channels,
            outgoing_capability_messages,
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
        let (capabilities, vm_on) = {
            let state = self.state().lock().await;
            (state.capabilities.clone(), state.streams.is_some())
        };
        let hooks = async {
            for (_, capability) in capabilities {
                capability.on_event(event).await?;
            }

            Ok(())
        };

        match event {
            CapabilityEvent::CheckpointPreStateChange if vm_on => {
                self.drive_channel_during(hooks).await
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

    /// Drives the guest channel and dispatches guest messages, capability
    /// messages, and checkpoint requests until `stop` fires or a fault
    /// occurs.
    pub async fn run(
        &self,
        mut stop: oneshot::Receiver<()>,
        checkpoint_requests: oneshot::Sender<CheckpointRequest>,
        mut capability_messages_out: CheckpointedSender<CapabilityMessage>,
        mut capability_messages_in: CheckpointedReceiver<CapabilityMessage>,
    ) -> Result<(), Fault> {
        let id = self.state.instance.id;
        let (
            mut channel,
            mut streams,
            mut from_guest,
            mut checkpoint_requests_receiver,
            mut outgoing_capability_messages_receiver,
            network,
        ) = {
            let mut state = self.state().lock().await;
            (
                state.channel.take().expect("Machine isn't already running"),
                state.streams.take(),
                state
                    .from_guest
                    .take()
                    .expect("Machine isn't already running"),
                state
                    .checkpoint_requests_receiver
                    .take()
                    .expect("Machine isn't already running"),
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

        let result = {
            let mut checkpoint_requests = Some(checkpoint_requests);
            let mut channel_active = streams.is_some();
            let (stop_channel, channel_stop) = oneshot::channel();
            let mut stop_channel = Some(stop_channel);
            let channel_running = async {
                if let Some(streams) = streams.as_mut() {
                    channel.run(streams, channel_stop).await
                } else {
                    pending().await
                }
            };
            tokio::pin!(channel_running);

            loop {
                tokio::select! {
                    _ = &mut stop => {
                        if channel_active {
                            if let Some(stop_channel) = stop_channel.take() {
                                let _ = stop_channel.send(());
                            }
                            break channel_running.await;
                        }
                        break Ok(());
                    }
                    result = &mut channel_running, if channel_active => {
                        channel_active = false;
                        if let Err(fault) = result {
                            break Err(fault);
                        }
                    }
                    Some((channel_name, message)) = from_guest.receive() => {
                        if let Err(fault) = self.dispatch_channel_message(&channel_name, message).await {
                            break Err(fault);
                        }
                    }
                    packets = next_packets(network.as_deref()) => {
                        for packet in packets {
                            self.dispatch_packet(packet).await;
                        }
                    }
                    Some(request) = checkpoint_requests_receiver.recv() => {
                        if let Some(sender) = checkpoint_requests.take() {
                            let _ = sender.send(request);
                        }
                    }
                    Some(message) = outgoing_capability_messages_receiver.receive() => {
                        if message.to.machine == id {
                            if let Err(fault) = self.dispatch_capability_message(message).await {
                                break Err(fault);
                            }
                        } else {
                            capability_messages_out.send(message);
                        }
                    }
                    Some(message) = capability_messages_in.receive() => {
                        if let Err(fault) = self.dispatch_capability_message(message).await {
                            break Err(fault);
                        }
                    }
                }
            }
        };

        let mut state = self.state().lock().await;
        state.channel = Some(channel);
        state.streams = streams;
        state.from_guest = Some(from_guest);
        state.checkpoint_requests_receiver = Some(checkpoint_requests_receiver);
        state.outgoing_capability_messages_receiver = Some(outgoing_capability_messages_receiver);

        result
    }

    /// Drives the running VM's guest channel, and gives the packets the guest
    /// sends to the network's owner, until `hooks` are done. What else
    /// [`Machine::run`] takes, like capability messages and checkpoint
    /// requests, waits for the next run.
    async fn drive_channel_during(
        &self,
        hooks: impl Future<Output = Result<(), Fault>>,
    ) -> Result<(), Fault> {
        let (mut channel, mut streams, mut from_guest, network) = {
            let mut state = self.state().lock().await;
            (
                state.channel.take().expect("Machine isn't running"),
                state.streams.take().expect("The VM is on"),
                state.from_guest.take().expect("Machine isn't running"),
                // A card no capability opened is never read.
                state
                    .network_owner
                    .as_ref()
                    .and_then(|_| self.state.network.lock().unwrap().clone()),
            )
        };

        let result = {
            let (stop_channel, channel_stop) = oneshot::channel();
            let channel_running = channel.run(&mut streams, channel_stop);
            tokio::pin!(hooks, channel_running);
            let mut channel_active = true;

            let done = loop {
                tokio::select! {
                    result = &mut hooks => break result,
                    packets = next_packets(network.as_deref()) => {
                        for packet in packets {
                            self.dispatch_packet(packet).await;
                        }
                    }
                    result = &mut channel_running, if channel_active => {
                        channel_active = false;
                        if let Err(fault) = result {
                            break Err(fault);
                        }
                    }
                    Some((channel_name, message)) = from_guest.receive() => {
                        if let Err(fault) = self.dispatch_channel_message(&channel_name, message).await {
                            break Err(fault);
                        }
                    }
                }
            };
            if done.is_ok() && channel_active {
                let _ = stop_channel.send(());
                channel_running.await
            } else {
                done
            }
        };

        let mut state = self.state().lock().await;
        state.channel = Some(channel);
        state.streams = Some(streams);
        state.from_guest = Some(from_guest);

        result
    }

    async fn dispatch_channel_message(
        &self,
        channel_name: &str,
        message: Value,
    ) -> Result<(), Fault> {
        let capability = {
            let state = self.state().lock().await;
            state.channel_owners.get(channel_name).map(|owner| {
                state
                    .capabilities
                    .iter()
                    .find(|(name, _)| *name == owner)
                    .expect("Channel owner is a registered capability")
                    .1
                    .clone()
            })
        };
        let Some(capability) = capability else {
            return Err(Fault::Guest("channel: Message for an unknown channel"));
        };

        capability.on_channel_message(channel_name, message).await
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

    /// Stops the VM, as [`Domain::shutdown`] does, and resets its guest channel
    /// for the next boot.
    pub async fn shutdown(&self, forceful: bool) -> Result<(), Fault> {
        let mut state = self.state().lock().await;
        state.vm.shutdown(forceful).await?;
        let (channel, to_guest, from_guest) = Channel::new(None);
        state.channel = Some(channel);
        state.streams = None;
        *self.state.to_guest.lock().unwrap() = to_guest;
        *self.state.network.lock().unwrap() = None;
        state.from_guest = Some(from_guest);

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
            DriveError::NoSpace => Fault::Guest("Archive: It leaves no room for the channels"),
            error => panic!("Creating the programs directory only fails on a full disk: {error:?}"),
        })
}
