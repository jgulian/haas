//! A channel from one sender to one receiver that saves with a checkpoint on
//! each end. The sender's checkpoint marks where it stood among its messages,
//! and the receiver's checkpoint saves every message before that mark it hasn't
//! received, so a channel opened from the two gives those first. The receiver
//! checkpoints either before `receive` reaches the mark, or right after
//! `receive` gives it as `Sent::Checkpoint`.

#[cfg(test)]
mod tests;

mod receiver;
mod sender;
mod state;

use std::sync::{Arc, Mutex};

use tokio::sync::watch;

pub use self::receiver::CheckpointedReceiver;
pub use self::sender::CheckpointedSender;
pub use self::state::CheckpointState;
use self::state::State;

pub fn channel<T>() -> (CheckpointedSender<T>, CheckpointedReceiver<T>) {
    ends(State::default())
}

pub fn open<T>(
    one: CheckpointState<T>,
    two: CheckpointState<T>,
) -> (CheckpointedSender<T>, CheckpointedReceiver<T>) {
    let state = one
        .0
        .or(two.0)
        .expect("One of the two ends' checkpoints has the channel's state");

    ends(state)
}

fn ends<T>(state: State<T>) -> (CheckpointedSender<T>, CheckpointedReceiver<T>) {
    let state = Arc::new(Mutex::new(state));
    let (arrived, arrivals) = watch::channel(());
    let sender = CheckpointedSender {
        state: state.clone(),
        arrived,
    };
    let receiver = CheckpointedReceiver { state, arrivals };

    (sender, receiver)
}
