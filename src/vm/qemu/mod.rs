//! The QEMU backend: one `qemu-system-x86_64` child per VM, with A/B checkpoint slots.
//!
//! A VM is spawned by [`QemuBuilder::spawn`], captured into slots with `persist`
//! (keeps running) or `hibernate` (leaves it stopped for `kill`), and started again
//! from a slot with `restore`.
//!
//! Start with [`lifecycle::Machine`], which orchestrates everything else:
//! - [`checkpoint`]: slot manifests, durable commit, and QMP disk and memory capture.
//! - [`process`]: the child process and its command line.
//! - [`control`]: QMP, guest agent and SSH clients for a running VM.
//! - [`disk`]: host disk files, from `qemu-img` chains to the ext4 workspace disk.
//! - [`layout`]: where QEMU's files live inside a [`VmDirectory`].
//! - [`image`]: preparing the Alpine guest image.
//! - [`host`] and [`config`]: shared helpers, timeouts and configuration.
//!
//! `process`, `control` and `disk` never import each other; `checkpoint` uses only
//! `control`, `disk` and `layout`. A helper needed by two of them belongs in `host`.
//!
//! # Assumptions
//! - Only this process reads or writes a VM directory, and its files are never corrupted.
//!   A crash can leave partial files in a slot, but never a partial manifest.
//!
//! # Properties
//! - Restoring a checkpoint brings back exactly the guest files and running processes it
//!   captured, even after the source VM dies, and a slot restores repeatedly unchanged.
//!   ([`tests/qemu.rs::real_checkpoint_lifecycle`](https://github.com/jgulian/haas/blob/main/tests/qemu.rs))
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

/// A cloneable handle to one running VM.
///
/// Owns the VM independently of the caller's stack: checkpoint operations run on a
/// spawned task, so cancelling the caller detaches rather than interrupting a capture.
/// Dropping the last handle kills a still-running child as a fallback; call `kill` to
/// await and reap termination.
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
    ///
    /// # Assumptions
    /// - `attachment` is `Some` exactly when the checkpointed VM was spawned with one.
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
