use std::{path::Path, time::SystemTime};

use rmpv::Value;
use serde::Serialize;
use tokio::{fs, sync::oneshot};

use super::controller::Controller;
use bridge::BridgeState;
use coordinator::leasing::Lease;
use domain::Fault;
use file_store::FileStore;

const PARTICIPANT_CHECKPOINT: &str = "participant";

/// What a worker keeps for the participants it runs, and what creates the one each lease holds.
pub trait Manager: Sized + Send + Sync + 'static {
    type Participant: Participant<Manager = Self>;

    /// The participant `lease` holds, before it's booted or restored.
    fn create(&self, lease: &Lease) -> impl Future<Output = Self::Participant> + Send;

    fn restore(
        &self,
        remote_checkpoint_root: &str,
    ) -> impl Future<Output = Self::Participant> + Send;
}

/// A workspace or an agent, for as long as one lease holds it. It starts with `boot`, or with
/// `restore` from a checkpoint, runs, and is paused for each local checkpoint until it's resumed
/// or killed.
pub trait Participant: Sized + Send {
    type Manager: Manager<Participant = Self>;

    /// Returns running, with the guest's clock at `at`.
    /// TODO: long term we should delete boot or move it into create.
    fn boot(
        &mut self,
        participant_controller: &mut Controller<'_>,
        at: SystemTime,
    ) -> impl Future<Output = Result<(), Fault>> + Send;

    fn run(
        &mut self,
        participant_controller: &mut Controller<'_>,
        checkpoint_requested: oneshot::Receiver<(String, &impl FileStore)>, // remote_checkpoint_root
        system_time: SystemTime,
    ) -> impl Future<Output = Result<SystemTime, Fault>> + Send;

    fn cleanup(self) -> impl Future<Output = ()> + Send;
}

/// What a participant saves at a checkpoint: what its domain gave and what its controller gave.
#[derive(Serialize)]
pub struct ParticipantCheckpoint<Save> {
    pub domain: Save,
    pub controller: Vec<BridgeState<Value>>,
}

impl<Save: Serialize> ParticipantCheckpoint<Save> {
    pub async fn put(
        &self,
        directory: &Path,
        remote_checkpoint_root: &str,
        file_store: &impl FileStore,
    ) -> Result<(), Fault> {
        let serialized =
            rmp_serde::to_vec_named(self).expect("A participant's checkpoint is msgpack");
        let file = directory.join(PARTICIPANT_CHECKPOINT);
        fs::write(&file, serialized)
            .await
            .map_err(|_| Fault::Domain("Participant checkpoint: Writing the file failed"))?;

        let key = format!("{remote_checkpoint_root}/{PARTICIPANT_CHECKPOINT}");
        file_store
            .put(&key, &file)
            .await
            .map_err(|_| Fault::Domain("File store: Putting a participant's checkpoint failed"))?;

        Ok(())
    }
}
