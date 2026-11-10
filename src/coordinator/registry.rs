//! How a worker registers itself, like a device: what it can take on, and which of the free leases
//! it takes. In core, a worker takes whatever is free while it still has room.
//!
//! Note: A worker registers the room it was started with, not measured from the machine, so it can
//! take on more than it has. That's a non-guarantee.

use std::sync::Arc;

use tokio::sync::{
    Mutex,
    mpsc::{self, Receiver, Sender},
};

use super::leasing::{Lease, renew};
use crate::{service::tunnel::manager::TunnelManager, storage::database::Database};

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
    pub(super) database: Database,
    pub(super) tunnels: TunnelManager,
}

impl WorkerHandle {
    pub(super) fn new(
        database: Database,
        tunnels: TunnelManager,
        worker: i64,
        kind: WorkerKind,
    ) -> WorkerHandle {
        let (lease_sender, leases) = mpsc::channel(1);
        let handle = WorkerHandle {
            room: Arc::new(Mutex::new(kind)),
            leases: Arc::new(Mutex::new(leases)),
            database,
            tunnels,
        };
        tokio::spawn(take_leases(worker, handle.clone(), lease_sender));

        handle
    }

    pub(crate) async fn next(&self) -> Lease {
        let mut leases = self.leases.lock().await;

        leases
            .recv()
            .await
            .expect("A registered worker's leases never stop")
    }
}

async fn take_leases(worker: i64, handle: WorkerHandle, leases: Sender<Lease>) {
    let mut free_leases = handle.database.listen_for_free_leases().await;
    let mut event_senders = Vec::new();
    loop {
        while let Some(taken) = handle.database.take_lease(worker).await {
            let (event_sender, events) = mpsc::channel(1);
            tokio::spawn(renew(
                handle.database.clone(),
                taken.target,
                taken.fence,
                event_sender.clone(),
            ));
            event_senders.push(event_sender);
            let lease = Lease::new(
                handle.clone(),
                taken.session,
                taken.target,
                taken.fence as u64,
                events,
            );
            leases
                .send(lease)
                .await
                .expect("The handle this holds keeps its leases open");
        }

        free_leases.recv().await.expect("Postgres is reachable");
    }
}
