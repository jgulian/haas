//! How a worker registers itself, like a device: what it can take on, and which of the free leases
//! it takes. In core, a worker takes whatever is free while it still has room.
//!
//! Note: A worker registers the room it was started with, not measured from the machine, so it can
//! take on more than it has. That's a non-guarantee.

use std::sync::Arc;

use tokio::sync::{Mutex, mpsc::Receiver};

use super::leasing::Lease;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WorkerKind {
    Workspace { memory_gbs: u64, cpus: u64 },
    Harness { slots: u64 },
}

/// A registered worker: the room it registered, and the leases it takes.
#[derive(Clone)]
pub(crate) struct WorkerHandle {
    room: Arc<Mutex<WorkerKind>>,
    leases: Arc<Mutex<Receiver<Lease>>>,
}

impl WorkerHandle {
    pub(crate) async fn next(&self) -> Lease {
        let mut leases = self.leases.lock().await;

        leases
            .recv()
            .await
            .expect("A registered worker's leases never stop")
    }
}
