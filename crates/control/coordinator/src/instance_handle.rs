use std::collections::HashMap;
use std::future::pending;
use std::sync::{Arc, Mutex as StdMutex};

#[cfg(feature = "testing")]
use checkpoint_queue::CheckpointedReceiver;
use checkpoint_queue::CheckpointedSender;
use domain::Fault;
use file_store::FileStore;
use futures_util::StreamExt;
use futures_util::future::try_join_all;
use futures_util::stream::FuturesUnordered;
use machine::{CapabilityMessage, Coordinator, SessionInstance};
use tunnel::{Tunnel, TunnelClosed, TunnelState};

/// Which command the instance completed to reach its barrier.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BarrierKind {
    Start,
    PauseAndSave,
}

/// Event sent from an [`InstanceHandle`] to the coordinator worker. Each
/// carries the `fence` of the lease its handle was made for, so the worker can
/// tell an event of the lease it holds from one of an earlier lease on the same
/// instance, which a stopping instance can still send.
#[cfg_attr(not(feature = "testing"), allow(unreachable_pub))]
#[derive(Clone, Debug, PartialEq)]
pub enum InstanceEvent {
    RequestCheckpoint {
        instance: SessionInstance,
        fence: i64,
        frozen: bool,
        fault: Option<String>,
    },
    BarrierReached {
        instance: SessionInstance,
        fence: i64,
        barrier: i64,
        kind: BarrierKind,
    },
    BarrierFailed {
        instance: SessionInstance,
        fence: i64,
        reason: String,
    },
}

/// An instance's end of the coordinator, which its machine runs for
/// ([`Coordinator`]).
pub struct InstanceHandle {
    instance: SessionInstance,
    /// The fence of the lease this handle was made for, which every event it
    /// sends carries.
    fence: i64,
    events: Arc<StdMutex<CheckpointedSender<InstanceEvent>>>,
    /// The instance's end of its tunnel to each other instance of its session,
    /// by the other's ID.
    tunnels: HashMap<usize, Tunnel>,
}

impl InstanceHandle {
    pub(crate) fn new(
        instance: SessionInstance,
        fence: i64,
        events: Arc<StdMutex<CheckpointedSender<InstanceEvent>>>,
        tunnels: HashMap<usize, Tunnel>,
    ) -> InstanceHandle {
        InstanceHandle {
            instance,
            fence,
            events,
            tunnels,
        }
    }

    /// Creates an in-memory [`InstanceHandle`], for a lease with fence 0 of a
    /// session with no other instance, paired with its outgoing event receiver
    /// for tests.
    #[cfg(feature = "testing")]
    pub fn testing(
        instance: SessionInstance,
    ) -> (InstanceHandle, CheckpointedReceiver<InstanceEvent>) {
        let (events_sender, events) = checkpoint_queue::channel();
        let events_sender = Arc::new(StdMutex::new(events_sender));
        let handle = InstanceHandle::new(instance, 0, events_sender, HashMap::new());

        (handle, events)
    }

    pub fn request_checkpoint(&self, frozen: bool, fault: Option<String>) {
        self.events
            .lock()
            .unwrap()
            .send(InstanceEvent::RequestCheckpoint {
                instance: self.instance,
                fence: self.fence,
                frozen,
                fault,
            });
    }

    /// Tells the coordinator the instance reached `barrier`, the number its
    /// `Start` or `PauseAndSave` command carried.
    pub fn barrier_reached(&self, barrier: i64, kind: BarrierKind) {
        self.events
            .lock()
            .unwrap()
            .send(InstanceEvent::BarrierReached {
                instance: self.instance,
                fence: self.fence,
                barrier,
                kind,
            });
    }

    /// Tells the coordinator the instance can't reach the barrier its `Start`
    /// or `PauseAndSave` command carried, because of `reason`, which faults
    /// its session.
    pub fn barrier_failed(&self, reason: String) {
        self.events
            .lock()
            .unwrap()
            .send(InstanceEvent::BarrierFailed {
                instance: self.instance,
                fence: self.fence,
                reason,
            });
    }

    /// Saves the instance's tunnels under `checkpoint_root` in `file_store`,
    /// once its machine stopped running for the checkpoint. It waits for each
    /// other instance of the session to do so too, and faults if one stopped
    /// instead. The messages on their way between two instances are in one of
    /// their saves ([`Tunnel::checkpoint`]).
    pub async fn checkpoint_tunnels(
        &mut self,
        checkpoint_root: &str,
        file_store: &impl FileStore,
    ) -> Result<(), Fault> {
        let saves = self.tunnels.iter_mut().map(|(&other, tunnel)| async move {
            let state = tunnel.checkpoint().await?;

            Ok((other, state))
        });
        let saved: HashMap<usize, TunnelState> = try_join_all(saves)
            .await
            .map_err(|TunnelClosed| Fault::Tunnel("Another instance stopped during a checkpoint"))?
            .into_iter()
            .collect();

        file_store
            .put_object(&saved_tunnels_key(checkpoint_root), &saved)
            .await
            .map_err(|_| Fault::Domain("File store: Putting an instance's tunnels failed"))
    }
}

impl Coordinator for InstanceHandle {
    fn request_checkpoint(&mut self, frozen: bool) {
        InstanceHandle::request_checkpoint(self, frozen, None);
    }

    /// A message to an instance the session doesn't have is dropped, as a guest
    /// can send a packet to any address.
    fn send(&mut self, message: CapabilityMessage) {
        if let Some(tunnel) = self.tunnels.get_mut(&message.to.machine) {
            let message =
                rmpv::ext::to_value(message).expect("CapabilityMessage serializes to msgpack");
            tunnel.to_other_end.send(message);
        }
    }

    async fn receive(&mut self) -> CapabilityMessage {
        let mut receives: FuturesUnordered<_> = self
            .tunnels
            .values_mut()
            .map(|tunnel| tunnel.from_other_end.receive())
            .collect();

        while let Some(received) = receives.next().await {
            if let Some(message) = received {
                return rmpv::ext::from_value(message)
                    .expect("A tunnel carries CapabilityMessage values");
            }
        }

        pending().await
    }
}

/// The tunnels an instance saved under `checkpoint_root` in `file_store`
/// ([`InstanceHandle::checkpoint_tunnels`]), by the ID of the instance at their
/// other end.
pub(crate) async fn fetch_saved_tunnels(
    checkpoint_root: &str,
    file_store: &impl FileStore,
) -> Result<HashMap<usize, TunnelState>, Fault> {
    file_store
        .fetch_object(&saved_tunnels_key(checkpoint_root))
        .await
        .map_err(|_| Fault::Domain("File store: Fetching an instance's tunnels failed"))
}

fn saved_tunnels_key(checkpoint_root: &str) -> String {
    format!("{checkpoint_root}/tunnels")
}
