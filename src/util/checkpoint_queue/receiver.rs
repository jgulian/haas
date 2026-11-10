use std::collections::VecDeque;

use tokio::sync::mpsc;

use super::{Sent, checkpoint::ReceiverCheckpoint};

pub(crate) struct CheckpointedReceiver<T> {
    pub(super) queue: mpsc::UnboundedReceiver<Sent<T>>,
    pub(super) unreceived: VecDeque<T>,
    pub(super) received: u64,
    pub(super) at_checkpoint: bool,
}

impl<T: Clone> CheckpointedReceiver<T> {
    pub(crate) async fn receive(&mut self) -> Option<Sent<T>> {
        assert!(
            !self.at_checkpoint,
            "The receiver checkpoints before it receives past a checkpoint"
        );
        let sent = match self.unreceived.pop_front() {
            Some(message) => Sent::Message(message),
            None => self.queue.recv().await?,
        };
        match sent {
            Sent::Message(_) => self.received += 1,
            Sent::Checkpoint => self.at_checkpoint = true,
        }

        Some(sent)
    }

    pub(crate) async fn checkpoint(&mut self) -> ReceiverCheckpoint<T> {
        if self.at_checkpoint {
            self.at_checkpoint = false;
        } else {
            loop {
                let sent = self
                    .queue
                    .recv()
                    .await
                    .expect("The sender checkpoints before it's dropped");
                match sent {
                    Sent::Message(message) => self.unreceived.push_back(message),
                    Sent::Checkpoint => break,
                }
            }
        }

        ReceiverCheckpoint {
            unreceived: self.unreceived.clone(),
            received: self.received,
        }
    }
}
