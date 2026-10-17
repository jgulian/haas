//! The QEMU backend: one `qemu-system-x86_64` child per VM, saved as a memory image plus
//! immutable disk files.
//!
//! A VM is spawned by [`QemuBuilder::spawn`], runs commands through [`Qemu::guest`], is saved
//! with [`Qemu::persist`] (keeps running on new overlays) or [`Qemu::hibernate`] (stops it,
//! leaving a [`Hibernated`] VM to kill), and is started again from a save's [`Manifest`] with
//! [`Qemu::restore`]. Callers name the directory a save's own files go in, and the manifest
//! lists every file; the workspace service uploads them to the file store. Every VM runs the
//! secure core plus the [capabilities](crate::capabilities) its configuration selects, which
//! these operations launch, plug, unplug and close at the points
//! [`Capability`](crate::capabilities) describes.
//!
//! Start with [`Qemu`], which ties a running [`machine::Machine`] to its guest channel:
//! - [`machine`]: the running QEMU process, its control clients, and the primitives saves use.
//! - [`checkpoint`]: persisting, hibernating and restoring a machine, and save manifests.
//! - [`process`]: the child process and its command line.
//! - [`control`]: QMP and guest agent clients for a running VM, and the SSH guest channel.
//! - [`disk`]: host disk files, from `qemu-img` chains to the ext4 workspace disk.
//! - [`layout`]: where QEMU's files live inside a VM directory.
//! - [`image`]: guest images, built on demand from recipes and named by their content.
//! - [`host`] and [`config`]: shared helpers, timeouts and configuration.
//!
//! `process`, `control` and `disk` never import each other. `machine` uses `process` and
//! `control`; `checkpoint` drives a `machine` with `control`, `disk` and `layout`. A helper
//! needed by two of them belongs in `host`.
//!
//! Each of the VM's two disks, the OS disk and the workspace disk, is a stack of files: a base
//! file and layers on top of it, each holding only what changed since the layer below. QEMU
//! writes only to the top layer. A save keeps the current files unchanged by putting a new,
//! empty layer on top for later writes. A save also includes the guest's memory, written to a
//! `memory.bin` file. QEMU calls writing and reading that file "migration", but nothing moves
//! between machines.
//!
//! The workspace service's `holder` module draws each kind of claim end to end, from the
//! database and file store down to the guest.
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
mod machine;
mod process;

use anyhow::Result;
use std::{fmt, path::Path, time::SystemTime};
use tracing::instrument;

use crate::{
    capabilities::{CapabilityHandles, CapabilityProvider},
    vm::Usage,
};

pub use builder::QemuBuilder;
pub use checkpoint::{CheckpointKind, Manifest};
pub use config::Accelerator;
pub(crate) use config::Nic;
pub use control::Guest;
pub(crate) use control::Qmp;
pub(crate) use disk::{Access, FreeSpace, Inode, InodeKind, OfflineDisk};
pub use image::{Base, Image, ImageMetadata, Images, Recipe};

use self::{
    layout::{ImageFiles, Runtime},
    machine::Machine,
};

/// One running VM.
///
/// A save takes it exclusively while running commands borrows it, so no command ever runs
/// while a save has the guest's CPUs stopped. Dropping it kills a still-running child as a
/// fallback; call `kill` to await and reap termination.
pub struct Qemu {
    machine: Machine,
    guest: Guest,
}

/// A VM a hibernation stopped, with its guest frozen: all that is left is to kill it.
pub struct Hibernated {
    machine: Machine,
}

/// A hibernation that failed, and the VM it was taken from, resumed and thawed unless `error`
/// says resuming failed too.
pub struct Unhibernated {
    pub vm: Box<Qemu>,
    pub error: anyhow::Error,
}

impl Qemu {
    pub fn builder(disk: impl AsRef<Path>) -> QemuBuilder {
        QemuBuilder::new(disk)
    }

    pub fn qmp_socket_path(&self) -> &Path {
        self.machine.qmp.socket()
    }

    /// Wraps a launched machine, reaching its guest with the SSH key in its image files.
    ///
    /// # Errors
    /// - The image files can't be read, or QMP reports no SSH forward.
    async fn new(machine: Machine) -> Result<Self> {
        let identity = ImageFiles::of(&machine.directory).identity();
        let identity = tokio::fs::try_exists(&identity).await?.then_some(identity);
        let known_hosts = Runtime::of(&machine.directory).known_hosts();
        let guest = Guest::connect(&machine.qmp, identity, known_hosts).await?;

        Ok(Self { machine, guest })
    }

    /// Takes a crash-consistent save and keeps running. Writes the save's own files, such as
    /// its memory image, into `save`, a new `/`-separated path relative to the VM directory,
    /// and returns the manifest naming every file of the save. The guest resumes, with its
    /// capabilities plugged from `capability_provider` again, even if the save fails.
    ///
    /// # Errors
    /// - A capability fails to unplug or plug, or QMP, migration, `qemu-img` or file system
    ///   failures; `save` may hold a partial memory image. A guest that fails to resume stays
    ///   stopped, and its error is attached.
    pub async fn persist(
        &mut self,
        save: &str,
        capability_provider: &CapabilityProvider,
    ) -> Result<Manifest> {
        checkpoint::persist(&mut self.machine, &self.guest, capability_provider, save).await
    }

    /// Takes a flat-disk save as `persist` does, leaving the guest stopped and frozen with its
    /// capabilities unplugged, so the VM can only be killed.
    ///
    /// # Errors
    /// - A capability fails to unplug, or guest, QMP, migration, `qemu-img` or file system
    ///   failures, with the VM handed back, resumed, thawed and plugged from `capability_provider`;
    ///   `save` may hold a partial memory image.
    pub async fn hibernate(
        mut self,
        save: &str,
        capability_provider: &CapabilityProvider,
    ) -> Result<(Manifest, Hibernated), Unhibernated> {
        match checkpoint::hibernate(&mut self.machine, &self.guest, capability_provider, save).await
        {
            Ok(manifest) => Ok((
                manifest,
                Hibernated {
                    machine: self.machine,
                },
            )),
            Err(error) => Err(Unhibernated {
                vm: Box::new(self),
                error,
            }),
        }
    }

    /// Starts a new runtime from a save, writing to new overlays on its disks, with the
    /// capabilities the save's configuration selects launched from `capability_provider` and bound to
    /// `capability_handles`. Disk files it
    /// creates are named with `token`, so VMs with different tokens can share `directory`.
    ///
    /// # Assumptions
    /// - `directory` holds every file `manifest` lists, and no VM still runs in `directory`.
    ///
    /// # Errors
    /// - File system, `qemu-img`, capability launch, QEMU launch or migration failures, or a
    ///   hibernated guest that does not thaw. A partly started runtime is left behind; the next
    ///   restore replaces it.
    #[instrument(name = "restore", skip_all)]
    pub async fn restore(
        manifest: Manifest,
        directory: &Path,
        token: i64,
        capability_provider: &CapabilityProvider,
        capability_handles: &CapabilityHandles,
    ) -> Result<Self> {
        Self::new(
            checkpoint::restore(
                manifest,
                directory,
                token,
                capability_provider,
                capability_handles,
            )
            .await?,
        )
        .await
    }

    /// The guest, for running commands in it.
    pub fn guest(&self) -> &Guest {
        &self.guest
    }

    /// Waits for guest SSH and the guest agent, then plugs the VM's capabilities from
    /// `capability_provider`, as each must be once its guest first answers after a spawn or a restore.
    ///
    /// # Errors
    /// - QEMU exits, or a capability fails to plug.
    #[instrument(skip_all)]
    pub async fn wait_until_ready(
        &mut self,
        capability_provider: &CapabilityProvider,
    ) -> Result<()> {
        self.machine.wait_until_ready(&self.guest).await?;

        self.machine
            .process
            .lives
            .plug(capability_provider, &self.machine.qmp, &self.guest)
            .await
    }

    /// The guest's clock, read through the guest agent.
    ///
    /// # Errors
    /// - The guest agent fails.
    pub async fn time(&self) -> Result<SystemTime> {
        self.machine.time().await
    }

    /// What this VM's QEMU process has used on the host since it started; a restored VM starts
    /// again from zero.
    ///
    /// # Errors
    /// - The process's cgroup or `/proc` files can't be read.
    pub fn usage(&self) -> Result<Usage> {
        self.machine.usage()
    }

    pub async fn kill(mut self) -> Result<()> {
        self.machine.kill().await
    }
}

impl fmt::Debug for Unhibernated {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.error, formatter)
    }
}

impl fmt::Display for Unhibernated {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.error, formatter)
    }
}

impl std::error::Error for Unhibernated {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.error.source()
    }
}

impl Hibernated {
    #[instrument(skip_all)]
    pub async fn kill(mut self) -> Result<()> {
        self.machine.kill().await
    }
}
