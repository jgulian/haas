use std::collections::VecDeque;

use serde::{Deserialize, Serialize};

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct State<T> {
    pub(super) unreceived: VecDeque<T>,
    pub(super) at_checkpoint: bool,
}

impl<T> Default for State<T> {
    fn default() -> State<T> {
        State {
            unreceived: VecDeque::new(),
            at_checkpoint: false,
        }
    }
}

impl<T: Clone> State<T> {
    pub(super) fn checkpoint(&mut self) -> CheckpointState<T> {
        if !self.at_checkpoint {
            self.at_checkpoint = true;
            return CheckpointState(None);
        }
        self.at_checkpoint = false;

        CheckpointState(Some(self.clone()))
    }
}

#[derive(Serialize, Deserialize)]
pub(crate) struct CheckpointState<T>(pub(super) Option<State<T>>);
