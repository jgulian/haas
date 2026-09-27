mod builder;
mod checkpoint;
mod config;
mod control;
mod disk;
mod host;
mod image;
mod layout;
mod lifecycle;
mod process;

use anyhow::Result;
use async_trait::async_trait;
use std::{path::Path, sync::Arc, time::Duration};
use tracing::instrument;

use crate::{
    network::NetworkAttachment,
    vm::{CheckpointSlot, CommandOutput, ImageMetadata, SlotFiles, Vm, VmDirectory},
};

pub use builder::QemuBuilder;
pub use config::{Accelerator, SshConfig};
use disk::QemuOfflineDisk;
pub use image::{Image, alpine};
use layout::Slot;
use lifecycle::Machine;

/// Owns one VM independently of the caller's stack. Drop kills a still-running
/// child as a fallback; call shutdown/kill to await and reap termination.
#[derive(Clone)]
pub struct Qemu {
    machine: Arc<Machine>,
}

impl Qemu {
    pub fn builder(disk: impl AsRef<Path>) -> QemuBuilder {
        QemuBuilder::new(disk)
    }

    pub fn qmp_socket_path(&self) -> &Path {
        self.machine.qmp_socket_path()
    }

    fn new(machine: Machine) -> Self {
        Self {
            machine: Arc::new(machine),
        }
    }
}

#[async_trait]
impl Vm for Qemu {
    type Config = QemuBuilder;
    type OfflineDisk = QemuOfflineDisk;

    /// The guest resumes even if checkpoint creation fails, and cancellation detaches.
    async fn persist(&self, slot: CheckpointSlot, generation: u64) -> Result<()> {
        let machine = self.machine.clone();

        tokio::spawn(async move { machine.persist(slot, generation).await }).await?
    }

    /// Leaves the guest stopped and frozen; failure resumes and thaws it, and cancellation detaches.
    async fn hibernate(&self, slot: CheckpointSlot, generation: u64) -> Result<()> {
        let machine = self.machine.clone();

        tokio::spawn(async move { machine.hibernate(slot, generation).await }).await?
    }

    /// Starts a new runtime writing to new overlays on the slot's disks.
    #[instrument(name = "restore", skip_all)]
    async fn restore(
        directory: &VmDirectory,
        slot: CheckpointSlot,
        attachment: Option<NetworkAttachment>,
    ) -> Result<Self> {
        Ok(Self::new(
            Machine::restore(directory, slot, attachment).await?,
        ))
    }

    async fn verify_slot_files(slot: &SlotFiles) -> Result<()> {
        Slot::from_files(slot).verify_disks().await
    }

    async fn remove_unreferenced_files(directory: &VmDirectory) -> Result<()> {
        layout::remove_unreferenced_disks(directory, None).await
    }

    async fn open_offline_disk(slot: &SlotFiles) -> Result<Self::OfflineDisk> {
        QemuOfflineDisk::open(slot).await
    }

    async fn spawn(
        config: Self::Config,
        archive: &Path,
        directory: &VmDirectory,
    ) -> Result<(Self, ImageMetadata)> {
        let image = ImageMetadata::read(config.disk_path()).await?;
        let vm = config.spawn(archive, directory, None).await?;

        Ok((vm, image))
    }

    /// Wait for guest SSH without changing guest configuration.
    async fn wait_until_ready(&self) -> Result<()> {
        self.machine.wait_until_ready().await
    }

    async fn exec_with_input(
        &self,
        command: &str,
        input: &[u8],
        duration: Option<Duration>,
    ) -> Result<CommandOutput> {
        self.machine.exec_with_input(command, input, duration).await
    }

    async fn kill(self) -> Result<()> {
        self.machine.kill().await
    }
}
