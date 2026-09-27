//! Virtual machines behind workspaces, independent of the hypervisor.
//!
//! [`Vm`] is the contract a backend implements; [`qemu`] is the only backend. Backends
//! own everything inside a [`VmDirectory`] except the slot and runtime locations and the
//! neutral checkpoint header, which live here so workspaces never depend on a backend.
mod checkpoint;
mod directory;
mod fs;
pub mod qemu;

use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::{path::Path, time::Duration};

use crate::network::NetworkAttachment;

pub(crate) use checkpoint::CheckpointHeader;
pub use checkpoint::{CheckpointKind, CheckpointSlot};
pub use directory::{RuntimeFiles, SlotFiles, VmDirectory};

/// Where the guest mounts the workspace disk.
pub(crate) const GUEST_WORKSPACE: &str = "/workspace";

/// The name of an image's metadata file, beside its disk.
pub(crate) const IMAGE_METADATA: &str = "metadata.json";

/// A hypervisor backend's VM: one guest with a live runtime and two checkpoint slots.
///
/// Workspaces drive every VM through this trait and never name a backend's files.
#[async_trait]
pub trait Vm: Send + Sync {
    type Config: Clone + Send + Sync;
    type OfflineDisk: OfflineDisk;

    /// Write a durable, crash-consistent checkpoint of `generation` into an empty slot, running.
    async fn persist(&self, slot: CheckpointSlot, generation: u64) -> Result<()>;

    /// Write a consistent, flat-disk checkpoint and leave the guest stopped for `kill`.
    async fn hibernate(&self, slot: CheckpointSlot, generation: u64) -> Result<()>;

    /// Start from a slot's checkpoint of either kind in a new runtime, leaving the slot unchanged.
    async fn restore(
        directory: &VmDirectory,
        slot: CheckpointSlot,
        attachment: Option<NetworkAttachment>,
    ) -> Result<Self>
    where
        Self: Sized;

    /// Fails unless every backend file a verified slot's manifest references exists.
    async fn verify_slot_files(slot: &SlotFiles) -> Result<()>
    where
        Self: Sized;

    /// Deletes backend files that neither slot references, while no VM runs in `directory`.
    async fn remove_unreferenced_files(directory: &VmDirectory) -> Result<()>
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

#[derive(Debug)]
pub struct CommandOutput {
    pub stdout: String,
    pub stderr: String,
    pub exit_code: i32,
}

impl CommandOutput {
    pub fn success(&self) -> bool {
        self.exit_code == 0
    }
}

/// Static guest information stored beside an image's disk as `metadata.json`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ImageMetadata {
    pub platform: String,
}

impl ImageMetadata {
    /// Reads the metadata beside `disk`.
    ///
    /// # Errors
    /// - The file is missing or unreadable, is not valid metadata, or has an empty platform.
    pub async fn read(disk: &Path) -> Result<Self> {
        let path = disk
            .parent()
            .context("Image disk needs a parent directory")?
            .join(IMAGE_METADATA);
        let bytes = tokio::fs::read(&path)
            .await
            .with_context(|| format!("Read image metadata: {}", path.display()))?;
        let metadata: Self = serde_json::from_slice(&bytes).context("Parse image metadata")?;
        ensure!(
            !metadata.platform.is_empty(),
            "Image platform cannot be empty"
        );

        Ok(metadata)
    }
}
