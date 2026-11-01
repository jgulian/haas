//! Taking, renewing and losing a worker's lease on one agent or one workspace, and which leases are
//! free to take.

use super::Coordinator;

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
    Claim(Lease),
    Lost(LeaseTarget),
}

#[derive(Debug, PartialEq)]
pub(crate) enum EndReason {
    Frozen,
    CouldNotStart(String),
    Lost,
}

pub(crate) struct Lease {
    coordinator: Coordinator,
    target: LeaseTarget,
    fence: u64,
}

impl Lease {
    pub(crate) async fn checkpoint(&mut self, frozen: bool) {
        unimplemented!("checkpoint: this tree has no storage::database to store it in");
    }

    pub(crate) async fn end(self, reason: EndReason) {
        unimplemented!("ending: this tree has no storage::database to store it in");
    }
}
