use std::time::SystemTime;

use rmpv::Value;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::sync::oneshot;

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
        lease: &Lease,
        participant_controller: &mut Controller<'_>,
        remote_checkpoint_root: &str,
        file_store: &impl FileStore,
        at: SystemTime,
    ) -> impl Future<Output = Result<Self::Participant, Fault>> + Send;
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

/// What a participant saves at a checkpoint: what it gave itself and what its controller gave.
#[derive(Serialize, Deserialize)]
pub struct ParticipantCheckpoint<Save> {
    pub participant: Save,
    pub controller: Vec<BridgeState<Value>>,
}

impl<Save: Serialize + Sync> ParticipantCheckpoint<Save> {
    pub async fn put(
        &self,
        remote_checkpoint_root: &str,
        file_store: &impl FileStore,
    ) -> Result<(), Fault> {
        let key = format!("{remote_checkpoint_root}/{PARTICIPANT_CHECKPOINT}");

        file_store
            .put_object(&key, self)
            .await
            .map_err(|_| Fault::Domain("File store: Putting a participant's checkpoint failed"))
    }
}

impl<Save: DeserializeOwned> ParticipantCheckpoint<Save> {
    pub async fn fetch(
        remote_checkpoint_root: &str,
        file_store: &impl FileStore,
    ) -> Result<ParticipantCheckpoint<Save>, Fault> {
        let key = format!("{remote_checkpoint_root}/{PARTICIPANT_CHECKPOINT}");

        file_store
            .fetch_object(&key)
            .await
            .map_err(|_| Fault::Domain("File store: Fetching a participant's checkpoint failed"))
    }
}
