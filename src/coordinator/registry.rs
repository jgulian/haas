//! How a worker registers itself, like a device: what it can take on, and which of the free leases
//! it takes. In core, a worker takes whatever is free while it still has room.
//!
//! Note: A worker registers the room it was started with, not measured from the machine, so it can
//! take on more than it has. That's a non-guarantee.

use std::sync::Arc;

use futures_util::StreamExt;
use tokio::sync::{
    Mutex,
    mpsc::{self, Receiver, Sender},
};

use super::leasing::{Lease, LeaseEvent, renew};
use crate::{
    service::tunnel::manager::TunnelManager,
    storage::database::{Database, checkpoints::CheckpointEvent},
};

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
        let lease_taker = LeaseTaker {
            worker,
            handle: handle.clone(),
            leases: lease_sender,
            event_senders: Vec::new(),
        };
        tokio::spawn(lease_taker.run());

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

struct LeaseTaker {
    worker: i64,
    handle: WorkerHandle,
    leases: Sender<Lease>,
    event_senders: Vec<(i64, Sender<LeaseEvent>)>,
}

impl LeaseTaker {
    async fn run(mut self) {
        let mut free_leases = self.handle.database.listen_for_free_leases().await;
        let mut checkpoint_events = self.handle.database.listen_for_checkpoint_events().await;

        self.take_free_leases().await;
        loop {
            tokio::select! {
                free_lease = free_leases.recv() => {
                    free_lease.expect("Postgres is reachable");
                    self.take_free_leases().await;
                }
                checkpoint_event = checkpoint_events.next() => {
                    let checkpoint_event = checkpoint_event.expect("Checkpoint events never stop");
                    self.forward_checkpoint_event(checkpoint_event).await;
                }
            }
        }
    }

    async fn take_free_leases(&mut self) {
        while let Some(taken) = self.handle.database.take_lease(self.worker).await {
            let (event_sender, events) = mpsc::channel(1);
            tokio::spawn(renew(
                self.handle.database.clone(),
                taken.target,
                taken.fence,
                event_sender.clone(),
            ));
            self.event_senders.push((taken.session, event_sender));
            let lease = Lease::new(
                self.handle.clone(),
                taken.session,
                taken.target,
                taken.fence as u64,
                events,
            );
            self.leases
                .send(lease)
                .await
                .expect("The handle this holds keeps its leases open");
        }
    }

    async fn forward_checkpoint_event(&self, checkpoint_event: CheckpointEvent) {
        for (lease_session, event_sender) in &self.event_senders {
            if *lease_session == checkpoint_event.session() {
                let _ = event_sender
                    .send(LeaseEvent::Checkpoint(checkpoint_event.clone()))
                    .await;
            }
        }
    }
}
