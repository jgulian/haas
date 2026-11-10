use std::collections::VecDeque;

use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use super::{receiver::CheckpointedReceiver, sender::CheckpointedSender};

#[derive(Serialize, Deserialize)]
pub(crate) struct SenderCheckpoint {
    pub(super) sent: u64,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct ReceiverCheckpoint<T> {
    pub(super) unreceived: VecDeque<T>,
    pub(super) received: u64,
}

pub(crate) fn open<T>(
    sender: SenderCheckpoint,
    receiver: ReceiverCheckpoint<T>,
) -> (CheckpointedSender<T>, CheckpointedReceiver<T>) {
    assert_eq!(
        sender.sent,
        receiver.received + receiver.unreceived.len() as u64,
        "The two checkpoints are of the same checkpoint"
    );
    let (queue, queued) = mpsc::unbounded_channel();
    let sender = CheckpointedSender {
        queue,
        sent: sender.sent,
    };
    let receiver = CheckpointedReceiver {
        queue: queued,
        unreceived: receiver.unreceived,
        received: receiver.received,
        at_checkpoint: false,
    };

    (sender, receiver)
}
