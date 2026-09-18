//! VM operations used by workspaces, independent of the underlying transport.
use std::{path::Path, time::Duration};

use anyhow::Result;
use async_trait::async_trait;

use super::qemu::{CommandOutput, Qemu, QemuBuilder, image::ImageMetadata};

#[async_trait]
pub trait Vm: Send + Sync {
    type Config: Clone + Send + Sync;
    type OfflineDisk: OfflineDisk;

    /// Publish a new checkpoint directory while continuing to run.
    async fn persist(&self, checkpoint: &Path) -> Result<()>;

    /// Publish a checkpoint and terminate this instance.
    async fn hibernate(self, checkpoint: &Path) -> Result<()>;

    async fn restore(checkpoint: &Path, work_dir: &Path) -> Result<Self>
    where
        Self: Sized;

    async fn open_offline_disk(checkpoint: &Path) -> Result<Self::OfflineDisk>;

    /// Start independent VM state under the manager-supplied directory.
    async fn spawn(config: Self::Config, work_dir: &Path) -> Result<(Self, ImageMetadata)>
    where
        Self: Sized;

    async fn wait_until_ready(&self, timeout: Duration) -> Result<()>;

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

#[async_trait]
impl Vm for Qemu {
    type Config = QemuBuilder;
    type OfflineDisk = super::qemu::offline::QemuOfflineDisk;

    async fn persist(&self, checkpoint: &Path) -> Result<()> {
        Qemu::persist(self, checkpoint).await?;

        Ok(())
    }

    async fn hibernate(self, checkpoint: &Path) -> Result<()> {
        Qemu::hibernate(self, checkpoint).await?;

        Ok(())
    }

    async fn restore(checkpoint: &Path, work_dir: &Path) -> Result<Self> {
        Qemu::restore(checkpoint, work_dir).await
    }

    async fn open_offline_disk(checkpoint: &Path) -> Result<Self::OfflineDisk> {
        super::qemu::offline::QemuOfflineDisk::open(checkpoint).await
    }

    async fn spawn(config: Self::Config, work_dir: &Path) -> Result<(Self, ImageMetadata)> {
        let image = ImageMetadata::read(config.disk_path()?).await?;
        let vm = config.work_dir(work_dir).spawn().await?;

        Ok((vm, image))
    }

    async fn wait_until_ready(&self, timeout: Duration) -> Result<()> {
        Qemu::wait_until_ready(self, timeout).await
    }

    async fn exec_with_input(
        &self,
        command: &str,
        input: &[u8],
        timeout: Option<Duration>,
    ) -> Result<CommandOutput> {
        Qemu::exec_with_input(self, command, input, timeout).await
    }

    async fn scp_to(&self, source: &Path, destination: &str) -> Result<()> {
        Qemu::scp_to(self, source, destination).await
    }

    async fn kill(self) -> Result<()> {
        Qemu::kill(self).await
    }
}
