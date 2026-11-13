//! Taking, renewing and losing a worker's lease on one agent or one workspace, and which leases are
//! free to take.

use std::time::{Duration, SystemTime};

use tokio::{
    sync::mpsc::{Receiver, Sender},
    time::{Instant, interval_at},
};

use super::{
    checkpoint::{Checkpoint, CheckpointId},
    registry::WorkerHandle,
    transport::StreamFull,
};
use crate::{
    service::tunnel::{Tunnel, TunnelMessage},
    storage::database::{
        Database,
        leases::{InstanceConfig, LEASE_DURATION, SessionMetadata},
        streams::StreamSide,
    },
};

const RENEW_EVERY: Duration = Duration::from_secs(LEASE_DURATION.as_secs() / 3);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct WorkspaceId(pub(crate) u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct AgentId(pub(crate) u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LeaseTarget {
    Workspace(WorkspaceId),
    Agent(AgentId),
}

impl LeaseTarget {
    fn instance_id(self) -> i64 {
        match self {
            LeaseTarget::Workspace(WorkspaceId(instance))
            | LeaseTarget::Agent(AgentId(instance)) => instance as i64,
        }
    }
}

pub(crate) enum LeaseEvent {
    /// Take a local checkpoint. Every message before this event is already in the checkpoint state.
    Checkpoint {
        id: CheckpointId,
        frozen: bool,
    },
    /// Delete every save up to and including this checkpoint.
    DeleteSaves(CheckpointId),
    Lost,
}

#[derive(Debug, PartialEq)]
pub(crate) enum EndReason {
    Frozen,
    CouldNotStart(String),
    Faulted(String),
    Lost,
}

#[derive(Debug, PartialEq)]
pub(crate) enum CheckpointError {
    LeaseLost,
    Abandoned,
}

pub(crate) struct Lease {
    worker: WorkerHandle,
    metadata: LeaseMetadata,
}

struct LeaseMetadata {
    session: i64,
    target: LeaseTarget,
    fence: u64,
    events: Receiver<LeaseEvent>,
}

impl Lease {
    pub(super) fn new(
        worker: WorkerHandle,
        session: i64,
        target: LeaseTarget,
        fence: u64,
        events: Receiver<LeaseEvent>,
    ) -> Lease {
        Lease {
            worker,
            metadata: LeaseMetadata {
                session,
                target,
                fence,
                events,
            },
        }
    }

    pub(crate) fn target(&self) -> LeaseTarget {
        self.metadata.target
    }

    /// The database of the worker holding this lease.
    pub(crate) fn database(&self) -> &Database {
        &self.worker.database
    }

    pub(crate) async fn session_metadata(&self) -> SessionMetadata {
        self.worker
            .database
            .session_metadata(self.metadata.session)
            .await
    }

    pub(crate) async fn instance_config(&self) -> InstanceConfig {
        self.worker
            .database
            .instance_config(self.metadata.target.instance_id())
            .await
    }

    pub(crate) async fn next(&mut self) -> LeaseEvent {
        self.metadata
            .events
            .recv()
            .await
            .expect("A held lease's events never stop")
    }

    pub(crate) fn start_checkpoint(&mut self, id: CheckpointId) -> Checkpoint<'_> {
        Checkpoint::new(self, id)
    }

    pub(crate) async fn open_stream<M: TunnelMessage>(
        &self,
        name: &str,
    ) -> Result<Tunnel<M>, StreamFull> {
        let session = self.metadata.session;
        let listened = self.worker.tunnels.listen(session, name);
        match self
            .worker
            .database
            .open_stream(self.metadata.target.instance_id(), name)
            .await?
        {
            StreamSide::First => Ok(listened),
            StreamSide::Second => Ok(self
                .worker
                .tunnels
                .open_to_first_end(&self.worker.database, session, name)
                .await
                .expect("The stream's first end is held by a worker")),
        }
    }

    pub(crate) async fn request_checkpoint(&mut self, frozen: bool) {
        unimplemented!("request_checkpoint: this tree has no storage::database to store it in");
    }

    pub(super) async fn register_checkpoint(
        &mut self,
        id: CheckpointId,
    ) -> Result<Option<SystemTime>, CheckpointError> {
        unimplemented!("register_checkpoint: this tree has no storage::database to store it in");
    }

    pub(crate) async fn end(self, reason: EndReason) {
        self.worker
            .database
            .end_lease(
                self.metadata.target.instance_id(),
                self.metadata.fence as i64,
                &reason,
            )
            .await;
    }
}

pub(super) async fn renew(
    database: Database,
    target: LeaseTarget,
    fence: i64,
    events: Sender<LeaseEvent>,
) {
    let mut renewals = interval_at(Instant::now() + RENEW_EVERY, RENEW_EVERY);
    loop {
        tokio::select! {
            _ = renewals.tick() => {
                if !database.renew_lease(target.instance_id(), fence).await {
                    let _ = events.send(LeaseEvent::Lost).await;

                    return;
                }
            }
            () = events.closed() => return,
        }
    }
}
