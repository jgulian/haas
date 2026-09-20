use std::{path::Path, time::Duration};

use anyhow::Result;
use async_trait::async_trait;

use super::{CommandOutput, Qemu, QemuBuilder, image::ImageMetadata, offline::QemuOfflineDisk};
use crate::workspace::vm::Vm;

#[async_trait]
impl Vm for Qemu {
    type Config = QemuBuilder;
    type OfflineDisk = QemuOfflineDisk;

    async fn persist(&self, checkpoint: &Path) -> Result<()> {
        Qemu::persist(self, checkpoint).await?;

        Ok(())
    }

    async fn hibernate(self, checkpoint: &Path) -> Result<()> {
        Qemu::hibernate(self, checkpoint).await?;

        Ok(())
    }

    async fn restore(checkpoint: &Path, work_dir: &Path) -> Result<Self> {
        Qemu::restore(checkpoint, work_dir, None).await
    }

    async fn open_offline_disk(checkpoint: &Path) -> Result<Self::OfflineDisk> {
        QemuOfflineDisk::open(checkpoint).await
    }

    async fn spawn(config: Self::Config, work_dir: &Path) -> Result<(Self, ImageMetadata)> {
        let image = ImageMetadata::read(config.disk_path()?).await?;
        let vm = config.spawn(work_dir, None).await?;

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
