//! Taking, renewing and losing a worker's lease on one agent or one workspace, and which leases are
//! free to take.

use std::time::SystemTime;

use tokio::sync::mpsc::Receiver;

use super::{
    checkpoint::{Checkpoint, CheckpointId},
    registry::WorkerHandle,
    transport::StreamFull,
};
use crate::{service::tunnel::Tunnel, storage::database::streams::StreamSide};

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

    pub(crate) async fn open_stream(&self, name: &str) -> Result<Tunnel, StreamFull> {
        let session = self.metadata.session;
        let listened = self.worker.tunnels.listen(session, name);
        match self
            .worker
            .database
            .open_stream(self.metadata.target.instance_id(), name)
            .await?
        {
            StreamSide::First => Ok(listened),
            StreamSide::Second => {
                let first_end = self
                    .worker
                    .database
                    .first_end_address(session, name)
                    .await
                    .expect("The stream's first end is held by a worker")
                    .parse()
                    .expect("A worker registers a socket address");

                Ok(self.worker.tunnels.open(first_end, session, name))
            }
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
        unimplemented!("ending: this tree has no storage::database to store it in");
    }
}
