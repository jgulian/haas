//! How the API, workspaces and agents coordinate, through the database and over direct channels:
//! which workers are registered, who holds each workspace and agent, the messages between them, the
//! signal each commit sends, the coordinated checkpoint, and the workspace clock. The API, the
//! workspace service and the harness reach those tables and channels only through it.
//!
//! Note: Every service uses it the same way. How each fits it into its own loop is left to that
//! service.

pub(crate) mod leasing;
pub(crate) mod registry;

use std::sync::Arc;

use tokio::sync::{Mutex, mpsc::Receiver};

use leasing::LeaseEvent;
use registry::WorkerKind;

#[derive(Clone)]
pub(crate) struct Coordinator {
    room: Arc<Mutex<WorkerKind>>,
    events: Arc<Mutex<Receiver<LeaseEvent>>>,
}

impl Coordinator {
    pub(crate) async fn register(kind: WorkerKind) -> Self {
        unimplemented!("registering: this tree has no storage::database to store it in");
    }

    pub(crate) async fn next(&self) -> LeaseEvent {
        let mut events = self.events.lock().await;

        events
            .recv()
            .await
            .expect("A registered worker's events never stop")
    }
}
