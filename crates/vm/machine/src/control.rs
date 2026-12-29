use std::any::Any;
use std::future::Future;
use std::ops::{Deref, DerefMut};
use std::pin::Pin;
use std::sync::{Arc, Mutex as StdMutex, Weak};

use async_trait::async_trait;
use rmpv::Value;
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, OwnedMutexGuard, watch};
use tokio::task::AbortHandle;

use crate::Capability;
use crate::background_tasks::BackgroundTasks;
use crate::checkpoint_requests::{CheckpointRequest, CheckpointRequests};
use crate::machine::MachineState;
use checkpoint_queue::CheckpointedSender;
use domain::network::GuestNetwork;
use domain::shell::GuestShell;
use domain::{Domain, DomainDrive};

/// Locked access to a machine's offline [`DomainDrive`], releasing the lock
/// when dropped.
pub struct DriveGuard(Box<dyn DerefMut<Target = dyn DomainDrive>>);

impl Deref for DriveGuard {
    type Target = dyn DomainDrive;

    fn deref(&self) -> &Self::Target {
        &**self.0
    }
}

impl DerefMut for DriveGuard {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut **self.0
    }
}

#[async_trait]
pub(crate) trait MachineControl: Send + Sync {
    /// The instance the machine runs as.
    fn instance(&self) -> SessionInstance;

    fn request_checkpoint(&self, frozen: bool, state_change: VmStateChange);

    fn send_message(&self, capability: &'static str, to: CapabilityAddress, value: Value);

    fn open_network(&self, capability: &'static str);

    fn send_packet(&self, packet: &[u8]);

    fn spawn(&self, task: Pin<Box<dyn Future<Output = ()> + Send>>) -> AbortHandle;

    // TODO: Delete this, with `Control::get_capability`, when we refactor
    // capabilities.
    async fn capabilities(&self) -> Vec<(&'static str, Arc<dyn Capability>)>;

    async fn shell(&self) -> Option<OwnedMutexGuard<dyn GuestShell>>;

    fn drive(&self) -> Option<DriveGuard>;
}

/// Owns a [`MachineState`] mutex alongside the synchronous state used by
/// [`Control`] so [`Control`] can hold a [`Weak`] reference without mentioning
/// `D`, creating a reference cycle, or contending with async VM calls on
/// [`MachineState`].
pub(crate) struct MachineStateHandle<D: Domain> {
    pub(crate) instance: SessionInstance,
    pub(crate) state: Arc<Mutex<MachineState<D>>>,
    pub(crate) checkpoint_requests: watch::Sender<CheckpointRequests>,
    /// The worker's end of the guest's network card, while the VM runs.
    pub(crate) network: StdMutex<Option<Arc<GuestNetwork>>>,
    pub(crate) outgoing_capability_messages_sender: StdMutex<CheckpointedSender<CapabilityMessage>>,
    pub(crate) background_tasks: StdMutex<BackgroundTasks>,
}

#[async_trait]
impl<D: Domain> MachineControl for MachineStateHandle<D> {
    fn instance(&self) -> SessionInstance {
        self.instance
    }

    fn request_checkpoint(&self, frozen: bool, state_change: VmStateChange) {
        let request = CheckpointRequest {
            frozen,
            state_change,
        };
        self.checkpoint_requests
            .send_modify(|requests| requests.add(request));
    }

    fn send_message(&self, capability: &'static str, to: CapabilityAddress, value: Value) {
        let from = CapabilityAddress {
            machine: self.instance.id,
            name: capability.to_owned(),
        };
        self.outgoing_capability_messages_sender
            .lock()
            .unwrap()
            .send(CapabilityMessage { from, to, value });
    }

    fn open_network(&self, capability: &'static str) {
        let mut state = self
            .state
            .try_lock()
            .expect("MachineState is unlocked when opening the network");
        let previous = state.network_owner.replace(capability.to_owned());
        assert!(
            previous.is_none(),
            "The network is opened by one capability"
        );
    }

    fn send_packet(&self, packet: &[u8]) {
        if let Some(network) = &*self.network.lock().unwrap() {
            network.write(packet);
        }
    }

    fn spawn(&self, task: Pin<Box<dyn Future<Output = ()> + Send>>) -> AbortHandle {
        self.background_tasks.lock().unwrap().spawn(task)
    }

    async fn capabilities(&self) -> Vec<(&'static str, Arc<dyn Capability>)> {
        self.state.lock().await.capabilities.clone()
    }

    async fn shell(&self) -> Option<OwnedMutexGuard<dyn GuestShell>> {
        let shell = self.state.lock().await.vm.shell().await;

        Some(shell.lock_owned().await)
    }

    fn drive(&self) -> Option<DriveGuard> {
        let guard = Arc::clone(&self.state)
            .try_lock_owned()
            .expect("MachineState is unlocked when taking the drive");

        OwnedMutexGuard::try_map(guard, |state| state.vm.drive())
            .ok()
            .map(|guard| DriveGuard(Box::new(guard)))
    }
}

/// Handle a [`crate::Capability`] uses to interact with its [`crate::Machine`].
///
/// Holds a [`Weak`] reference to the machine's state so capabilities can store
/// it without forming a reference cycle. It can't be cloned, so a background
/// task only gets one from [`Control::spawn`], which keeps the machine alive for
/// it.
pub struct Control {
    state: Weak<dyn MachineControl>,
    capability: &'static str,
}

impl Control {
    pub(crate) fn new<D: Domain>(
        state: &Arc<MachineStateHandle<D>>,
        capability: &'static str,
    ) -> Control {
        let state: Arc<dyn MachineControl> = Arc::clone(state) as Arc<dyn MachineControl>;

        Control {
            state: Arc::downgrade(&state),
            capability,
        }
    }

    fn state(&self) -> Arc<dyn MachineControl> {
        self.state
            .upgrade()
            .expect("Machine is alive when using Control")
    }

    /// The instance the capability's machine runs as, whose ID names the
    /// machine in capability addresses.
    pub fn instance(&self) -> SessionInstance {
        self.state().instance()
    }

    /// Requests a checkpoint, frozen or not, that makes `state_change` to the
    /// VM. The changes requested are all made, in order, one to a checkpoint,
    /// whoever requested the checkpoint. A request that's still waiting at a
    /// checkpoint is in its save.
    pub fn request_checkpoint(&self, frozen: bool, state_change: VmStateChange) {
        self.state().request_checkpoint(frozen, state_change);
    }

    pub fn send_message(&self, to: CapabilityAddress, value: Value) {
        self.state().send_message(self.capability, to, value);
    }

    /// Connects the guest's network card to this capability, which is given
    /// the packets the guest sends on it ([`crate::Capability::on_packet`]).
    /// Until a capability opens it, the card is connected to nothing: nothing
    /// reads it, so the guest is answered nothing and what it sends is lost.
    pub fn open_network(&self) {
        self.state().open_network(self.capability);
    }

    /// Sends `packet`, an IPv4 packet no larger than the card's MTU, to the
    /// guest's network card. It's dropped while the guest is off, as a network
    /// drops it.
    pub fn send_packet(&self, packet: &[u8]) {
        self.state().send_packet(packet);
    }

    /// Starts `task`, given a [`Control`] of its own, in the background. It runs
    /// between hooks and during saves too, until it ends, it's cancelled with the
    /// handle this gives, or the [`crate::Machine`] is dropped, which cancels it.
    /// The machine's VM and capabilities are only dropped once it has ended.
    pub fn spawn<F>(&self, task: impl FnOnce(Control) -> F) -> AbortHandle
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let machine = self.state();
        let task = task(Control {
            state: Weak::clone(&self.state),
            capability: self.capability,
        });
        let kept_alive = Arc::clone(&machine);

        machine.spawn(Box::pin(async move {
            task.await;
            drop(kept_alive);
        }))
    }

    /// The machine's capability `C`, if it was added.
    pub async fn get_capability<C: Capability>(&self) -> Option<Arc<C>> {
        let capabilities = self.state().capabilities().await;

        capabilities.into_iter().find_map(|(_, capability)| {
            let capability: Arc<dyn Any + Send + Sync> = capability;
            capability.downcast().ok()
        })
    }

    /// Gives a locked handle to the guest's shell when the machine is on.
    pub async fn shell(&self) -> Option<OwnedMutexGuard<dyn GuestShell>> {
        self.state().shell().await
    }

    /// Gives a locked handle to the VM's offline drive when the machine is off.
    pub fn drive(&self) -> Option<DriveGuard> {
        self.state().drive()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum VmStateChange {
    None,
    Boot,
    Shutdown,
    ForceShutdown,
}

/// An instance of a session. Its `id` is unique only within its session,
/// where it alone names the instance, as [`CapabilityAddress::machine`] does,
/// so outside its session the instance is named by both.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct SessionInstance {
    pub session: i64,
    pub id: usize,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapabilityAddress {
    pub machine: usize, // Instance Id
    pub name: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CapabilityMessage {
    pub from: CapabilityAddress,
    pub to: CapabilityAddress,
    pub value: Value,
}
