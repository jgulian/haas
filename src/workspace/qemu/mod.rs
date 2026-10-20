//! The QEMU backend: one `qemu-system-x86_64` child per VM, saved as a memory image plus
//! immutable disk files.
//!
//! A VM is spawned by [`QemuBuilder::spawn`], runs commands through [`Qemu::guest`], is saved
//! with [`Qemu::snapshot`], and is started again from a save's [`Manifest`] with
//! [`Qemu::restore`]. A hibernation is a snapshot whose VM is then killed and whose save is
//! flattened with [`Manifest::flatten`]. Callers name the directory a save's own files go in, and the manifest
//! lists every file; the workspace service uploads them to the file store. Every VM runs its
//! base plus the [capabilities](crate::workspace::capabilities) its configuration selects,
//! which these operations launch, run before each snapshot and after each resume, and close at
//! the points [`Capability`](crate::workspace::capabilities) describes.
//!
//! Start with [`Qemu`], which ties a running [`process::Process`] to its guest channel:
//! - [`process`]: the running QEMU process, its control clients, and the primitives saves use;
//!   the child process and its command line.
//! - [`checkpoint`]: snapshotting and restoring a machine, and save manifests.
//! - [`process::qmp`], [`process::qga`] and [`process::guest`]: QMP and guest agent
//!   clients for a running VM, and the guest it runs commands in through the `exec` guest
//!   channel.
//! - `checkpoint::disk`, [`host::qemu_img`] and [`builder`]: host disk files, from
//!   `qemu-img` chains to the ext4 workspace disk.
//! - [`checkpoint::memory`]: the guest's RAM, shared with QEMU, and the layers saves keep of it.
//! - [`process::layout`] and [`checkpoint::layout`]: where QEMU's files live inside a VM
//!   directory.
//! - [`image`]: guest images, built on demand from recipes and named by their content.
//! - [`host`] and [`config`]: shared helpers, timeouts and configuration.
//!
//! `process`, `control`, `disk` and `memory` never import each other, except that `process`
//! maps the guest's RAM from `memory`. `machine` uses `process` and `control`; `checkpoint`
//! drives a `machine` with `control`, `disk`, `memory` and `layout`. A helper
//! needed by two of them belongs in `host`.
//!
//! Each of the VM's two disks, the OS disk and the workspace disk, is a stack of files: a base
//! file and layers on top of it, each holding only what changed since the layer below. QEMU
//! writes only to the top layer. A save keeps the current files unchanged by putting a new,
//! empty layer on top for later writes. A save also includes the guest's memory: its RAM as a
//! chain of layers that each hold the pages changed since the one before, as [`checkpoint::memory`]
//! explains, and its device state, written to a `memory.bin` file. QEMU calls writing and
//! reading that file "migration", but nothing moves between machines.
//!
//! The workspace service's `claim` module draws each kind of claim end to end, from the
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
mod host;
mod image;
mod process;

use anyhow::Result;
use std::{path::Path, time::SystemTime};
use tracing::instrument;

use crate::{
    database::Usage,
    timing::{GUEST_BOOT_LIMIT, GUEST_RESUME_LIMIT},
    workspace::{
        capabilities::{CapabilityHandles, CapabilityProvider, CapabilityStates, ResumeFrom},
        channel::ChannelEnd,
    },
};

pub use builder::QemuBuilder;
pub use checkpoint::{Manifest, SnapshotPurpose};
pub use config::Accelerator;
pub(crate) use config::{GUEST_WORKSPACE, Nic};
pub use image::{Base, ImageMetadata, Recipe, VmImage, VmImageCache};
pub use process::guest::{CommandOutput, Guest};
pub(crate) use process::{guest::quote, qga::Qga};

use self::{checkpoint::Chains, process::Process};

/// One running VM.
///
/// A save takes it exclusively while running commands borrows it, so no command ever runs
/// while a save has the guest's CPUs stopped. Dropping it kills a still-running child as a
/// fallback; call `kill` to await and reap termination.
pub struct Qemu {
    process: Process,
    guest: Guest,
    chains: Chains,
}

impl Qemu {
    pub fn builder(disk: impl AsRef<Path>) -> QemuBuilder {
        QemuBuilder::new(disk)
    }

    pub fn qmp_socket_path(&self) -> &Path {
        self.process.qmp.socket()
    }

    /// Takes a crash-consistent save for `purpose`, as [`checkpoint::snapshot`] describes:
    /// after a checkpoint the VM keeps running, and after a hibernation it is only left to kill.
    /// Writes the save's own files, such as its memory image, into `save`, a new `/`-separated
    /// path relative to the VM directory, and returns the manifest naming every file of the
    /// save.
    pub async fn snapshot(
        &mut self,
        save: &str,
        purpose: SnapshotPurpose,
        capability_provider: &CapabilityProvider,
    ) -> Manifest {
        checkpoint::snapshot(
            &mut self.process,
            &mut self.chains,
            &self.guest,
            capability_provider,
            save,
            purpose,
        )
        .await
    }

    /// Starts a new runtime from a save, writing to new overlays on its disks, with the
    /// capabilities the save's configuration selects launched from `capability_provider` and bound to
    /// `capability_handles`. Disk files it
    /// creates are named with `token`, so VMs with different tokens can share `directory`.
    /// Once the save's memory is loaded, its capabilities resume with what they kept in the
    /// save, before the guest's clock is set to this host's: the clock resumes at the time of
    /// the save, and the guest agent refuses to set it while a hibernation's filesystems are
    /// still frozen.
    ///
    /// # Assumptions
    /// - `directory` holds every file `manifest` lists, and no VM still runs in `directory`.
    ///
    /// # Errors
    /// - File system, `qemu-img`, capability launch, QEMU launch or migration failures, a
    ///   capability that fails to resume, or a guest agent that fails to set the clock. A partly
    ///   started runtime is left behind; the next restore replaces it.
    #[instrument(name = "restore", skip_all)]
    pub async fn restore(
        manifest: Manifest,
        directory: &Path,
        token: i64,
        capability_provider: &CapabilityProvider,
        capability_handles: &CapabilityHandles,
    ) -> Result<Self> {
        let (process, guest, chains) = checkpoint::restore(
            &manifest,
            directory,
            token,
            capability_provider,
            capability_handles,
        )
        .await?;
        let mut vm = Self {
            process,
            guest,
            chains,
        };
        vm.process
            .lives
            .after_resume(
                capability_provider,
                ResumeFrom::Restore,
                manifest.capabilities,
                &vm.process.qga,
                &vm.guest,
            )
            .await?;
        vm.process.set_clock().await?;

        Ok(vm)
    }

    /// The guest, for running commands in it.
    pub fn guest(&self) -> &Guest {
        &self.guest
    }

    /// Declares the guest channel `name` on this VM and returns its host end, for a guest
    /// program that opens it with `channel.py` after this returns.
    ///
    /// # Panics
    /// - `name` was declared already on this VM, as `exec` is.
    pub fn channel(&self, name: &'static str) -> ChannelEnd {
        self.process.channels.declare(name)
    }

    /// Waits until the guest is ready, as [`Process::wait_until_ready`] describes, within
    /// [`GUEST_BOOT_LIMIT`] of a boot or [`GUEST_RESUME_LIMIT`] of a restore. Then, for a
    /// spawned VM, resumes its capabilities from `capability_provider`, as each must be once its
    /// guest first answers. A restored VM's capabilities already resumed in [`Qemu::restore`].
    ///
    /// # Errors
    /// - The guest isn't ready in time, as [`Process::wait_until_ready`] lists, or a capability
    ///   fails to resume.
    #[instrument(skip_all)]
    pub async fn wait_until_ready(
        &mut self,
        capability_provider: &CapabilityProvider,
    ) -> Result<()> {
        if self.process.lives.first_resume() == ResumeFrom::Restore {
            return self.process.wait_until_ready(GUEST_RESUME_LIMIT).await;
        }

        self.process.wait_until_ready(GUEST_BOOT_LIMIT).await?;

        self.process
            .lives
            .after_resume(
                capability_provider,
                ResumeFrom::Boot,
                CapabilityStates::default(),
                &self.process.qga,
                &self.guest,
            )
            .await
    }

    /// The guest's clock, read through the guest agent.
    ///
    /// # Errors
    /// - The guest agent fails.
    pub async fn time(&self) -> Result<SystemTime> {
        self.process.time().await
    }

    /// What this VM's QEMU process has used on the host since it started; a restored VM starts
    /// again from zero.
    ///
    /// # Errors
    /// - The process's cgroup or `/proc` files can't be read.
    pub fn usage(&self) -> Result<Usage> {
        self.process.usage()
    }

    #[instrument(skip_all)]
    pub async fn kill(mut self) -> Result<()> {
        self.process.kill().await
    }
}
