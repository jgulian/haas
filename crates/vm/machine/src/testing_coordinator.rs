use std::future::pending;
use std::sync::Arc;

use tokio::sync::Notify;

use crate::{CapabilityMessage, Coordinator};
use checkpoint_queue::{CheckpointedReceiver, CheckpointedSender};

/// Test-only [`Coordinator`] enabled by the `testing` feature. It takes no
/// checkpoint itself, but says when its machine requests one.
pub struct TestingCoordinator {
    /// Notified when the machine requests a checkpoint.
    pub checkpoint_requested: Arc<Notify>,
    to_peer: CheckpointedSender<CapabilityMessage>,
    from_peer: CheckpointedReceiver<CapabilityMessage>,
}

impl TestingCoordinator {
    /// The coordinators of two machines, each of which gives its machine every
    /// message the other's sends. One is enough for a machine without peers.
    pub fn pair() -> (TestingCoordinator, TestingCoordinator) {
        let (to_second, from_first) = checkpoint_queue::channel();
        let (to_first, from_second) = checkpoint_queue::channel();
        let coordinator = |to_peer, from_peer| TestingCoordinator {
            checkpoint_requested: Arc::default(),
            to_peer,
            from_peer,
        };

        (
            coordinator(to_second, from_second),
            coordinator(to_first, from_first),
        )
    }
}

impl Coordinator for TestingCoordinator {
    fn request_checkpoint(&mut self, _frozen: bool) {
        self.checkpoint_requested.notify_one();
    }

    fn send(&mut self, message: CapabilityMessage) {
        self.to_peer.send(message);
    }

    async fn receive(&mut self) -> CapabilityMessage {
        match self.from_peer.receive().await {
            Some(message) => message,
            None => pending().await,
        }
    }
}
