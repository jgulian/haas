//! Taking, renewing and losing a worker's lease on one agent or one workspace, and which leases are
//! free to take.

use std::time::SystemTime;

use tokio::sync::mpsc::Receiver;

use super::{
    checkpoint::{Checkpoint, CheckpointId},
    registry::WorkerHandle,
    transport::{Stream, StreamFull},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct WorkspaceId(pub(crate) u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct AgentId(pub(crate) u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LeaseTarget {
    Workspace(WorkspaceId),
    Agent(AgentId),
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
    target: LeaseTarget,
    fence: u64,
    events: Receiver<LeaseEvent>,
}

impl Lease {
    pub(crate) fn target(&self) -> LeaseTarget {
        self.target
    }

    pub(crate) async fn next(&mut self) -> LeaseEvent {
        self.events
            .recv()
            .await
            .expect("A held lease's events never stop")
    }

    pub(crate) fn start_checkpoint(&mut self, id: CheckpointId) -> Checkpoint<'_> {
        Checkpoint::new(self, id)
    }

    pub(crate) async fn open_stream(&mut self, name: &str) -> Result<Stream, StreamFull> {
        unimplemented!("open_stream: this tree has no storage::database to store it in");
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
