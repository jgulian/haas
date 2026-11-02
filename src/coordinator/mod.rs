//! How the API, workspaces and agents coordinate, through the database and over direct channels:
//! which workers are registered, who holds each workspace and agent, the messages between them, the
//! signal each commit sends, the coordinated checkpoint, and the workspace clock. The API, the
//! workspace service and the harness reach those tables and channels only through it.
//!
//! Note: Every service uses it the same way. How each fits it into its own loop is left to that
//! service.

pub(crate) mod checkpoint;
pub(crate) mod leasing;
pub(crate) mod registry;
pub(crate) mod transport;

use std::sync::Arc;

use tokio::sync::{Mutex, mpsc::Receiver};

use leasing::Lease;
use registry::WorkerKind;

#[derive(Clone)]
pub(crate) struct Coordinator {
    room: Arc<Mutex<WorkerKind>>,
    leases: Arc<Mutex<Receiver<Lease>>>,
}

impl Coordinator {
    pub(crate) async fn register(kind: WorkerKind) -> Self {
        unimplemented!("registering: this tree has no storage::database to store it in");
    }

    pub(crate) async fn next(&self) -> Lease {
        let mut leases = self.leases.lock().await;

        leases
            .recv()
            .await
            .expect("A registered worker's leases never stop")
    }
}
