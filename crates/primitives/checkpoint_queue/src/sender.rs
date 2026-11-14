use std::sync::{Arc, Mutex};

use tokio::sync::watch;

use super::state::{CheckpointState, State};

pub struct CheckpointedSender<T> {
    pub(super) state: Arc<Mutex<State<T>>>,
    pub(super) arrived: watch::Sender<()>,
}

impl<T: Clone> CheckpointedSender<T> {
    pub fn send(&mut self, message: T) {
        self.state.lock().unwrap().unreceived.push_back(message);
        let _ = self.arrived.send(());
    }

    pub fn checkpoint(&mut self) -> CheckpointState<T> {
        self.state.lock().unwrap().checkpoint()
    }
}
