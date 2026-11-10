//! A channel from one sender to one receiver that saves with a checkpoint on each end. The
//! sender's checkpoint marks where it stood among its messages, and the receiver's checkpoint
//! saves every message before that mark it hasn't received, so a channel opened from the two gives
//! those first. The receiver checkpoints either before `receive` reaches the mark, or right after
//! `receive` gives it as `Sent::Checkpoint`.

#[cfg(test)]
mod tests;

mod checkpoint;
mod receiver;
mod sender;

use std::collections::VecDeque;

use serde::{Deserialize, Serialize};

pub(crate) use self::{
    checkpoint::{ReceiverCheckpoint, SenderCheckpoint, open},
    receiver::CheckpointedReceiver,
    sender::CheckpointedSender,
};

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Sent<T> {
    Message(T),
    Checkpoint,
}

pub(crate) fn channel<T>() -> (CheckpointedSender<T>, CheckpointedReceiver<T>) {
    let sender = SenderCheckpoint { sent: 0 };
    let receiver = ReceiverCheckpoint {
        unreceived: VecDeque::new(),
        received: 0,
    };

    open(sender, receiver)
}
