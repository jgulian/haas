//! VM operations used by workspaces, independent of the underlying transport.
use std::{path::Path, time::Duration};

use anyhow::Result;
use async_trait::async_trait;

use super::{
    layout::{CheckpointSlot, SlotFiles, VmDirectory},
    qemu::{CommandOutput, ImageMetadata},
};

#[async_trait]
pub trait Vm: Send + Sync {
    type Config: Clone + Send + Sync;
    type OfflineDisk: OfflineDisk;

    /// Write a durable, crash-consistent checkpoint of `generation` into an empty slot, running.
    async fn persist(&self, slot: CheckpointSlot, generation: u64) -> Result<()>;

    /// Write a consistent, flat-disk checkpoint and leave the guest stopped for `kill`.
    async fn hibernate(&self, slot: CheckpointSlot, generation: u64) -> Result<()>;

    /// Start from a slot's checkpoint of either kind in a new runtime, leaving the slot unchanged.
    async fn restore(directory: &VmDirectory, slot: CheckpointSlot) -> Result<Self>
    where
        Self: Sized;

    async fn open_offline_disk(slot: &SlotFiles) -> Result<Self::OfflineDisk>;

    /// Start in a new runtime inside an existing VM directory, with `archive` at /workspace.
    async fn spawn(
        config: Self::Config,
        archive: &Path,
        directory: &VmDirectory,
    ) -> Result<(Self, ImageMetadata)>
    where
        Self: Sized;

    async fn wait_until_ready(&self) -> Result<()>;

    async fn exec_with_input(
        &self,
        command: &str,
        input: &[u8],
        timeout: Option<Duration>,
    ) -> Result<CommandOutput>;

    async fn exec(&self, command: &str) -> Result<CommandOutput> {
        self.exec_with_input(command, &[], None).await
    }

    async fn kill(self) -> Result<()>;
}

/// Read-only files of a checkpoint's workspace filesystem, which the guest mounts at
/// /workspace. Opening this handle does not resume the VM.
#[async_trait]
pub trait OfflineDisk: Send + Sync {
    async fn read_file(&self, path: &Path) -> Result<OfflineFile>;
}

/// A guest path as stored in a checkpoint.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OfflineFile {
    Regular(Vec<u8>),
    Directory,
    Missing,
}
