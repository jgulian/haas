//! VM operations used by workspaces, independent of the underlying transport.
use std::{path::Path, time::Duration};

use anyhow::Result;
use async_trait::async_trait;

use super::qemu::{CommandOutput, ImageMetadata};

#[async_trait]
pub trait Vm: Send + Sync {
    type Config: Clone + Send + Sync;
    type OfflineDisk: OfflineDisk;

    /// Publish a new checkpoint directory while continuing to run.
    async fn persist(&self, checkpoint: &Path) -> Result<()>;

    /// Publish a checkpoint and leave the guest stopped for `kill`; after failure or
    /// cancellation the instance remains usable.
    async fn hibernate(&self, checkpoint: &Path) -> Result<()>;

    async fn restore(checkpoint: &Path, work_dir: &Path) -> Result<Self>
    where
        Self: Sized;

    async fn open_offline_disk(checkpoint: &Path) -> Result<Self::OfflineDisk>;

    /// Start independent VM state under the manager-supplied directory, with the tar.gz
    /// `archive` extracted at /workspace.
    async fn spawn(
        config: Self::Config,
        archive: &Path,
        work_dir: &Path,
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
