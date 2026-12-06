//! How a coordinated checkpoint is taken and rolled back: who takes part (the workspace, which
//! leads it, and its agent), the order they take their local checkpoints in, when a checkpoint
//! commits, what the recovery line records, and how a rollback spreads. The commit also writes each
//! agent's new log rows, so a row reaches the database only once the recovery line holds it. Once a
//! new recovery line commits, it asks each participant to delete the saves the new line doesn't
//! use. The agent, the workspace, or a capability through its workspace can ask for one.

use std::time::SystemTime;

use super::leasing::Lease;
use sessions::checkpoints::CheckpointError;

pub(crate) struct Checkpoint<'lease> {
    lease: &'lease mut Lease,
    id: i64,
}

impl<'lease> Checkpoint<'lease> {
    pub(super) fn new(lease: &'lease mut Lease, id: i64) -> Self {
        Checkpoint { lease, id }
    }

    pub(crate) fn frozen(&self) -> bool {
        unimplemented!("frozen: this tree has no storage::database to read it from");
    }

    pub(crate) async fn finish(self, paused_at: SystemTime) -> Result<(), CheckpointError> {
        self.lease.register_checkpoint(self.id, paused_at).await
    }
}
