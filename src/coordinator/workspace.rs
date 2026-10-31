//! What passes between the coordinator and one claimed workspace: the messages the coordinator
//! puts in the claim's inbox, and the calls the claim makes back.

use std::time::SystemTime;

use super::{checkpoint::LocalCheckpoint, messages::Request, transport::Positions};

/// Coordinator to claim: one bounded inbox per claim.
#[derive(Debug)]
pub(crate) enum ToClaim {
    /// A request for the capability it names.
    Request(Request),
    /// Take a local checkpoint for `epoch`. With `freeze`, its commit freezes the workspace.
    Checkpoint { epoch: u64, freeze: bool },
    /// `epoch` committed, so resume at session time `resume_at`.
    Committed { epoch: u64, resume_at: SystemTime },
    /// `epoch` committed with a freeze, so the workspace doesn't start again.
    Frozen { epoch: u64 },
    /// Restore from `save`, with the channels read up to `positions`, then say it's loaded.
    Restore {
        epoch: u64,
        save: SaveKey,
        positions: Positions,
    },
    /// Every participant loaded `epoch`'s restore, so resume at session time `at`.
    Resume { epoch: u64, at: SystemTime },
    /// Delete every save but `keep`, then say they're deleted.
    DeleteSaves { keep: Vec<SaveKey> },
    /// A newer holder took the lease, so stop without a save.
    LeaseLost,
}

/// Claim to coordinator: the handle a claim gets when the registry spawns it. Each call is one
/// fenced write.
pub(crate) trait Participant {
    /// Records the claim's local checkpoint for `epoch`.
    async fn checkpoint_done(
        &self,
        epoch: u64,
        local: LocalCheckpoint<SaveKey>,
    ) -> Result<(), LeaseLost>;

    /// Says the restore for `epoch` is loaded.
    async fn loaded(&self, epoch: u64) -> Result<(), LeaseLost>;

    /// Says the saves the last `DeleteSaves` didn't keep are gone.
    async fn saves_deleted(&self) -> Result<(), LeaseLost>;

    /// Asks for a coordinated checkpoint, whose commit freezes the workspace with `freeze`.
    async fn ask_checkpoint(&self, freeze: bool) -> Result<(), LeaseLost>;

    /// Gives up the claim, for `reason`.
    async fn end(self, reason: EndReason);
}

/// Where one of the workspace's saves is in the file store.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SaveKey(pub(crate) String);

/// A newer holder's fence refused the write, so the claim has lost its lease.
#[derive(Debug)]
pub(crate) struct LeaseLost;

/// Why a claim gave up its workspace.
#[derive(Debug, PartialEq)]
pub(crate) enum EndReason {
    /// A checkpoint with a freeze committed, and the saves it replaced are deleted.
    Frozen,
    /// The guest or the setup script failed before the first checkpoint, with the error the user
    /// sees.
    CouldNotStart(String),
}
