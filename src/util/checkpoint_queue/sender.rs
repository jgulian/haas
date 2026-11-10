use tokio::sync::mpsc;

use super::{Sent, checkpoint::SenderCheckpoint};

pub(crate) struct CheckpointedSender<T> {
    pub(super) queue: mpsc::UnboundedSender<Sent<T>>,
    pub(super) sent: u64,
}

impl<T> CheckpointedSender<T> {
    pub(crate) fn send(&mut self, message: T) {
        self.sent += 1;
        let _ = self.queue.send(Sent::Message(message));
    }

    pub(crate) fn checkpoint(&mut self) -> SenderCheckpoint {
        let _ = self.queue.send(Sent::Checkpoint);

        SenderCheckpoint { sent: self.sent }
    }
}
