//! The QEMU backend: one `qemu-system-x86_64` child per VM, saved as a memory image plus
//! immutable disk files.
//!
//! A VM is spawned by [`QemuBuilder::spawn`], saved with [`Qemu::persist`] (keeps running on
//! new overlays) or [`Qemu::hibernate`] (leaves it stopped for `kill`), and started again
//! from a save's [`Manifest`] with [`Qemu::restore`]. Callers name the directory a save's own
//! files go in, and the manifest lists every file; the workspace service uploads them to the
//! file store.
//!
//! Start with [`lifecycle::Machine`], which orchestrates everything else:
//! - [`checkpoint`]: save manifests, syncing a save's files, and QMP disk and memory capture.
//! - [`process`]: the child process and its command line.
//! - [`control`]: QMP, guest agent and SSH clients for a running VM.
//! - [`disk`]: host disk files, from `qemu-img` chains to the ext4 workspace disk.
//! - [`layout`]: where QEMU's files live inside a VM directory.
//! - [`image`]: preparing the Alpine guest image.
//! - [`host`] and [`config`]: shared helpers, timeouts and configuration.
//!
//! `process`, `control` and `disk` never import each other; `checkpoint` uses only
//! `control`, `disk` and `layout`. A helper needed by two of them belongs in `host`.
//!
//! # Assumptions
//! - Only this process reads or writes a VM directory, and its files are never corrupted.
//!   A crash can leave partial files behind, but a manifest is only returned once every file
//!   it lists is complete and synced, and those files are never modified afterwards.
//!
//! # Properties
//! - Restoring a save brings back exactly the guest files and running processes it captured,
//!   even on another host after the source VM dies.
//!   ([`tests/qemu.rs::real_workspace_saves_restores_and_hibernates_through_the_file_store`](https://github.com/jgulian/haas/blob/main/tests/qemu.rs))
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
use std::{
    path::Path,
    sync::Arc,
    time::{Duration, SystemTime},
};
use tracing::instrument;

use crate::{
    network::NetworkAttachment,
    vm::{CommandOutput, Usage},
};

pub use builder::QemuBuilder;
pub use checkpoint::{CheckpointKind, Manifest};
pub use config::{Accelerator, SshConfig};
pub use disk::{OfflineDisk, OfflineFile};
pub use image::{Image, alpine};
use lifecycle::Machine;

/// A cloneable handle to one running VM.
///
/// Owns the VM independently of the caller's stack: save operations run on a spawned task,
/// so cancelling the caller detaches rather than interrupting a capture. Dropping the last
/// handle kills a still-running child as a fallback; call `kill` to await and reap
/// termination.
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

    /// Takes a crash-consistent save and keeps running. Writes the save's own files, such as
    /// its memory image, into `save`, a new `/`-separated path relative to the VM directory,
    /// and returns the manifest naming every file of the save. The guest resumes even if the
    /// save fails, and cancellation detaches.
    ///
    /// # Errors
    /// - QMP, migration, `qemu-img` or file system failures; `save` may hold a partial memory
    ///   image.
    pub async fn persist(&self, save: &str) -> Result<Manifest> {
        let machine = self.machine.clone();
        let save = save.to_owned();

        tokio::spawn(async move { machine.persist(&save).await }).await?
    }

    /// Takes a flat-disk save as `persist` does, then leaves the guest stopped and frozen for
    /// `kill`. Failure resumes and thaws it, and cancellation detaches.
    ///
    /// # Errors
    /// - Guest, QMP, migration, `qemu-img` or file system failures; `save` may hold a partial
    ///   memory image.
    pub async fn hibernate(&self, save: &str) -> Result<Manifest> {
        let machine = self.machine.clone();
        let save = save.to_owned();

        tokio::spawn(async move { machine.hibernate(&save).await }).await?
    }

    /// Starts a new runtime from a save, writing to new overlays on its disks. Disk files it
    /// creates are named with `token`, so VMs with different tokens can share `directory`.
    ///
    /// # Assumptions
    /// - `directory` holds every file `manifest` lists, and no VM still runs in `directory`.
    /// - `attachment` is `Some` exactly when the saved VM was spawned with one.
    ///
    /// # Errors
    /// - File system, `qemu-img`, launch or migration failures, or a hibernated guest that
    ///   does not thaw. A partly started runtime is left behind; the next restore replaces it.
    #[instrument(name = "restore", skip_all)]
    pub async fn restore(
        manifest: Manifest,
        directory: &Path,
        token: i64,
        attachment: Option<NetworkAttachment>,
    ) -> Result<Self> {
        Ok(Self::new(
            Machine::restore(manifest, directory, token, attachment).await?,
        ))
    }

    /// Waits for guest SSH without changing guest configuration.
    ///
    /// # Errors
    /// - QEMU exits, or resuming a stopped guest fails.
    pub async fn wait_until_ready(&self) -> Result<()> {
        self.machine.wait_until_ready().await
    }

    /// Runs `command` in the guest over SSH with `input` on its stdin.
    ///
    /// # Errors
    /// - SSH fails or the command exceeds `duration`; a non-zero exit is not an error.
    pub async fn exec_with_input(
        &self,
        command: &str,
        input: &[u8],
        duration: Option<Duration>,
    ) -> Result<CommandOutput> {
        self.machine.exec_with_input(command, input, duration).await
    }

    /// Runs `command` in the guest over SSH with stdin from the host file `input` and stdout
    /// into the host file `output`, byte for byte.
    ///
    /// # Errors
    /// - A host file can't be opened or created, SSH fails, or the command exceeds
    ///   `duration`; a non-zero exit is not an error.
    pub async fn exec_files(
        &self,
        command: &str,
        input: Option<&Path>,
        output: Option<&Path>,
        duration: Duration,
    ) -> Result<CommandOutput> {
        self.machine
            .exec_files(command, input, output, duration)
            .await
    }

    pub async fn exec(&self, command: &str) -> Result<CommandOutput> {
        self.exec_with_input(command, &[], None).await
    }

    /// The guest's clock, read through the guest agent.
    ///
    /// # Errors
    /// - Resuming a stopped guest fails, or the guest agent fails.
    pub async fn time(&self) -> Result<SystemTime> {
        self.machine.time().await
    }

    /// What this VM's QEMU process has used on the host since it started; a restored VM starts
    /// again from zero.
    ///
    /// # Errors
    /// - The process's cgroup or `/proc` files can't be read.
    pub async fn usage(&self) -> Result<Usage> {
        self.machine.usage().await
    }

    pub async fn kill(self) -> Result<()> {
        self.machine.kill().await
    }
}
