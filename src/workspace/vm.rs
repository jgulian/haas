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

    /// Start independent VM state under the manager-supplied directory.
    async fn spawn(config: Self::Config, work_dir: &Path) -> Result<(Self, ImageMetadata)>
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

    async fn scp_to(&self, source: &Path, destination: &str) -> Result<()>;

    async fn kill(self) -> Result<()>;
}

/// Read-only guest files from a checkpoint. Opening this handle does not resume the VM.
#[async_trait]
pub trait OfflineDisk: Send + Sync {
    async fn read_file(&self, path: &Path) -> Result<Vec<u8>>;
}
