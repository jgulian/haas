use std::sync::{Arc, Mutex};

use tokio::sync::watch;

use super::state::{CheckpointState, State};

pub(crate) struct CheckpointedReceiver<T> {
    pub(super) state: Arc<Mutex<State<T>>>,
    pub(super) arrivals: watch::Receiver<()>,
}

impl<T: Clone> CheckpointedReceiver<T> {
    pub(crate) async fn receive(&mut self) -> Option<T> {
        loop {
            let message = self.take();
            if message.is_some() {
                return message;
            }
            if self.arrivals.changed().await.is_err() {
                return self.take();
            }
        }
    }

    pub(crate) fn checkpoint(&mut self) -> CheckpointState<T> {
        self.state.lock().unwrap().checkpoint()
    }

    fn take(&mut self) -> Option<T> {
        self.state.lock().unwrap().unreceived.pop_front()
    }
}
