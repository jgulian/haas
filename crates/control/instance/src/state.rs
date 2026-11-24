use std::time::SystemTime;

use serde::{Deserialize, Serialize};

use domain::{DomainSave, Fault};
use file_store::FileStore;
use firecracker::FirecrackerCheckpointState;
use instance_config::InstanceConfig;
use machine::{MachineSave, VmStateChange};
use qemu::QemuCheckpointState;

const INSTANCE_CHECKPOINT: &str = "instance";

/// Lifecycle state of an instance's VM.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum LifecycleState {
    Booted,
    Shutdown,
    Crashed,
}

/// Persistent state of an [`crate::Instance`]: its configuration and VM
/// lifecycle state.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct InstanceState {
    pub config: InstanceConfig,
    pub lifecycle: LifecycleState,
    pub requested_lifecycle: VmStateChange,
}

impl InstanceState {
    /// Creates an initial state for `config` in [`LifecycleState::Shutdown`].
    pub fn new(config: InstanceConfig) -> InstanceState {
        InstanceState {
            config,
            lifecycle: LifecycleState::Shutdown,
            requested_lifecycle: VmStateChange::None,
        }
    }
}

/// Serialized machine save for whichever VM backend an [`crate::Instance`]
/// runs.
#[derive(Serialize, Deserialize)]
pub(crate) enum MachineCheckpoint {
    Qemu(MachineSave<QemuCheckpointState>),
    Firecracker(MachineSave<FirecrackerCheckpointState>),
}

impl MachineCheckpoint {
    /// Returns the timestamp when the saved VM was paused.
    pub(crate) fn system_time(&self) -> SystemTime {
        match self {
            MachineCheckpoint::Qemu(save) => save.system_time(),
            MachineCheckpoint::Firecracker(save) => save.system_time(),
        }
    }
}

/// Checkpoint payload stored for an [`crate::Instance`] in a [`FileStore`].
#[derive(Serialize, Deserialize)]
pub(crate) struct InstanceSave {
    pub(crate) state: InstanceState,
    pub(crate) machine: MachineCheckpoint,
}

impl InstanceSave {
    /// Serializes and stores this instance checkpoint under
    /// `remote_checkpoint_root` in `file_store`.
    pub(crate) async fn put(
        &self,
        remote_checkpoint_root: &str,
        file_store: &impl FileStore,
    ) -> Result<(), Fault> {
        let key = format!("{remote_checkpoint_root}/{INSTANCE_CHECKPOINT}");

        file_store
            .put_object(&key, self)
            .await
            .map_err(|_| Fault::Domain("File store: Putting an instance's checkpoint failed"))
    }

    /// Fetches and deserializes an instance checkpoint from
    /// `remote_checkpoint_root` in `file_store`.
    pub(crate) async fn fetch(
        remote_checkpoint_root: &str,
        file_store: &impl FileStore,
    ) -> Result<InstanceSave, Fault> {
        let key = format!("{remote_checkpoint_root}/{INSTANCE_CHECKPOINT}");

        file_store
            .fetch_object(&key)
            .await
            .map_err(|_| Fault::Domain("File store: Fetching an instance's checkpoint failed"))
    }
}
