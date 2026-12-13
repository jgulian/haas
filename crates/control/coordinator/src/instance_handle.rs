use std::sync::{Arc, Mutex as StdMutex};

use checkpoint_queue::{CheckpointedReceiver, CheckpointedSender};
use machine::{CapabilityMessage, SessionInstance};
use tokio::sync::{Mutex, oneshot};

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
    Send {
        instance: SessionInstance,
        fence: i64,
        message: CapabilityMessage,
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

pub struct InstanceHandle {
    instance: SessionInstance,
    /// The fence of the lease this handle was made for, which every event it
    /// sends carries.
    fence: i64,
    events: Arc<StdMutex<CheckpointedSender<InstanceEvent>>>,
    incoming: Mutex<CheckpointedReceiver<CapabilityMessage>>,
}

impl InstanceHandle {
    pub(crate) fn new(
        instance: SessionInstance,
        fence: i64,
        events: Arc<StdMutex<CheckpointedSender<InstanceEvent>>>,
        incoming: CheckpointedReceiver<CapabilityMessage>,
    ) -> InstanceHandle {
        InstanceHandle {
            instance,
            fence,
            events,
            incoming: Mutex::new(incoming),
        }
    }

    /// Creates an in-memory [`InstanceHandle`], for a lease with fence 0,
    /// paired with its incoming message sender and outgoing event receiver
    /// for tests.
    #[cfg(feature = "testing")]
    pub fn testing(
        instance: SessionInstance,
    ) -> (
        InstanceHandle,
        CheckpointedSender<CapabilityMessage>,
        CheckpointedReceiver<InstanceEvent>,
    ) {
        let (events_sender, events) = checkpoint_queue::channel();
        let (incoming_sender, incoming) = checkpoint_queue::channel();
        let handle = InstanceHandle::new(
            instance,
            0,
            Arc::new(StdMutex::new(events_sender)),
            incoming,
        );

        (handle, incoming_sender, events)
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

    pub fn send(&self, message: CapabilityMessage) {
        self.events.lock().unwrap().send(InstanceEvent::Send {
            instance: self.instance,
            fence: self.fence,
            message,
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

    pub async fn receive(&self, stop: &mut oneshot::Receiver<()>) -> Option<CapabilityMessage> {
        let mut incoming = self.incoming.lock().await;

        tokio::select! {
            _ = stop => None,
            message = incoming.receive() => message,
        }
    }
}
