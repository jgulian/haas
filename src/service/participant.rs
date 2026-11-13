use std::time::SystemTime;

use rmpv::Value;

use super::controller::Controller;
use crate::{
    coordinator::{leasing::Lease}, domain::Fault,
    storage::file_store::FileStore,
    util::bridge::BridgeState,
};

/// What a worker keeps for the participants it runs, and what creates the one each lease holds.
pub(super) trait Manager: Sized {
    type Participant: Participant<Manager = Self>;

    /// The participant `lease` holds, before it's booted or restored.
    async fn create(&self, lease: &Lease) -> Self::Participant;

    async fn restore(&self, remote_checkpoint_root: &str) -> Self::Participant;
}

/// A workspace or an agent, for as long as one lease holds it. It starts with `boot`, or with
/// `restore` from a checkpoint, runs, and is paused for each local checkpoint until it's resumed
/// or killed.
pub(super) trait Participant: Sized {
    type Manager: Manager<Participant = Self>;

    /// Returns running, with the guest's clock at `at`.
    async fn boot(&mut self, at: SystemTime) -> Result<(), Fault>;

    async fn run(&self, participant_controller: &mut Controller<'_>) -> Result<(), Fault>;

    /// Pauses and puts its checkpoint under `remote_checkpoint_root`. It stays paused until
    /// `resume`. Returns the time it paused at.
    async fn pause_and_checkpoint(
        &self,
        participant_controller: &mut Controller<'_>,
        remote_checkpoint_root: &str,
        file_store: &impl FileStore,
    ) -> Result<SystemTime, Fault>;

    /// Resumes the paused participant, with the guest's clock set to `at`.
    async fn resume(
        &self,
        participant_controller: &mut Controller<'_>,
        at: SystemTime,
    ) -> Result<(), Fault>;

    async fn cleanup(self);
}

/// What a participant saves at a checkpoint: what its domain gave and what its controller gave.
pub(super) struct ParticipantCheckpoint<Save> {
    pub(super) domain: Save,
    pub(super) controller: Vec<BridgeState<Value>>,
}
