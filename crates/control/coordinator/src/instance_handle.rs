use std::sync::{Arc, Mutex as StdMutex};

use checkpoint_queue::{CheckpointedReceiver, CheckpointedSender};
use machine::CapabilityMessage;
use tokio::sync::{Mutex, oneshot};

/// Event sent from an [`InstanceHandle`] to the coordinator worker.
#[cfg_attr(not(feature = "testing"), allow(unreachable_pub))]
#[derive(Clone, Debug, PartialEq)]
pub enum InstanceEvent {
    RequestCheckpoint {
        instance_id: usize,
        frozen: bool,
    },
    Fault {
        instance_id: usize,
        reason: String,
    },
    Send {
        instance_id: usize,
        message: CapabilityMessage,
    },
}

pub struct InstanceHandle {
    instance_id: usize,
    events: Arc<StdMutex<CheckpointedSender<InstanceEvent>>>,
    incoming: Mutex<CheckpointedReceiver<CapabilityMessage>>,
}

impl InstanceHandle {
    pub(crate) fn new(
        instance_id: usize,
        events: Arc<StdMutex<CheckpointedSender<InstanceEvent>>>,
        incoming: CheckpointedReceiver<CapabilityMessage>,
    ) -> InstanceHandle {
        InstanceHandle {
            instance_id,
            events,
            incoming: Mutex::new(incoming),
        }
    }

    /// Creates an in-memory [`InstanceHandle`] paired with its incoming message sender and
    /// outgoing event receiver for tests.
    #[cfg(feature = "testing")]
    pub fn testing(
        instance_id: usize,
    ) -> (
        InstanceHandle,
        CheckpointedSender<CapabilityMessage>,
        CheckpointedReceiver<InstanceEvent>,
    ) {
        let (events_sender, events) = checkpoint_queue::channel();
        let (incoming_sender, incoming) = checkpoint_queue::channel();
        let handle = InstanceHandle::new(
            instance_id,
            Arc::new(StdMutex::new(events_sender)),
            incoming,
        );

        (handle, incoming_sender, events)
    }

    pub fn request_checkpoint(&self, frozen: bool) {
        self.events
            .lock()
            .unwrap()
            .send(InstanceEvent::RequestCheckpoint {
                instance_id: self.instance_id,
                frozen,
            });
    }

    pub fn fault(&self, reason: String) {
        self.events.lock().unwrap().send(InstanceEvent::Fault {
            instance_id: self.instance_id,
            reason,
        });
    }

    pub fn send(&self, message: CapabilityMessage) {
        self.events.lock().unwrap().send(InstanceEvent::Send {
            instance_id: self.instance_id,
            message,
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
