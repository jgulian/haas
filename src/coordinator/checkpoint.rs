//! How a coordinated checkpoint is taken and rolled back: who takes part (the workspace, which
//! leads it, and its agent), the order they take their local checkpoints in, when a checkpoint
//! commits, what the recovery line records, and how a rollback spreads. The agent, the workspace,
//! or a capability through its workspace can ask for one.

use std::time::SystemTime;

use super::transport::Positions;

/// One coordinated checkpoint. Later checkpoints have higher IDs.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct CheckpointId(pub(crate) u64);

/// What the coordinator tells a participant.
pub(crate) enum Signal<P> {
    /// Take a local checkpoint.
    Checkpoint(CheckpointId),
    /// Resume at session time T: after a commit, or once every participant has loaded.
    Resume(SystemTime),
    /// The checkpoint committed with a freeze, so the participant doesn't start again.
    Frozen,
    /// Restore from this local checkpoint, then say it's loaded.
    Restore(LocalCheckpoint<P>),
    /// Delete the files of checkpoints up to and including this one.
    Delete(CheckpointId),
}

/// What a participant asks the coordinator for.
#[derive(Debug, PartialEq)]
pub(crate) enum Ask {
    Checkpoint,
    /// A checkpoint whose commit freezes every participant.
    Freeze,
    /// A checkpoint whose commit restores every participant from it.
    Restart,
}

/// One participant's part of a recovery line.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct LocalCheckpoint<P> {
    pub(crate) participant: P,
    pub(crate) positions: Positions,
    /// The guest clock at the pause.
    pub(crate) clock: SystemTime,
}

/// A participant's side of coordinated checkpoints.
pub(crate) trait Checkpoints<P> {
    /// The next signal. Cancel safe.
    async fn next(&self) -> Signal<P>;

    async fn done(&self, local: LocalCheckpoint<P>);

    async fn loaded(&self);

    async fn ask(&self, ask: Ask);
}
