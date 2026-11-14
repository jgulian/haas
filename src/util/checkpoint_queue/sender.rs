use std::sync::{Arc, Mutex};

use tokio::sync::watch;

use super::state::{CheckpointState, State};

pub(crate) struct CheckpointedSender<T> {
    pub(super) state: Arc<Mutex<State<T>>>,
    pub(super) arrived: watch::Sender<()>,
}

impl<T: Clone> CheckpointedSender<T> {
    pub(crate) fn send(&mut self, message: T) {
        self.state.lock().unwrap().unreceived.push_back(message);
        let _ = self.arrived.send(());
    }

    pub(crate) fn checkpoint(&mut self) -> CheckpointState<T> {
        self.state.lock().unwrap().checkpoint()
    }
}
