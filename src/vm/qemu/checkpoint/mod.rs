//! Saves of a running [`Machine`]: snapshotting and restoring one, the manifest naming a save's
//! files, and making those files durable.
//!
//! A save is the files its [`Manifest`] lists. Each file is complete and synced before
//! [`snapshot`] or [`Manifest::flatten`] returns the manifest, and is never modified again.
//! Start at [`snapshot`].
mod migration;
#[cfg(test)]
mod tests;

use std::{
    fs::Permissions,
    io::ErrorKind,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result};
use futures_util::future::try_join_all;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tracing::{Instrument, info_span, instrument};

use self::migration::{load, save_memory};
use super::{
    super::fs::sync_file,
    config::Config,
    control::Guest,
    disk::{self, OfflineDisk, overlays},
    layout::{self, DiskChains, DiskFiles, ImageFiles, MemoryFiles, Runtime},
    machine::Machine,
    memory::GuestRam,
};
use crate::capabilities::{CapabilityHandles, CapabilityProvider, CapabilityStates, ResumeFrom};

/// What a snapshot of a VM is for, which its capabilities' `before_snapshot` is told.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SnapshotPurpose {
    /// A quick save that keeps the VM running and its disks crash-consistent.
    Checkpoint,
    /// A save that stops the VM with flat disks, swapping it out until a restore.
    Hibernate,
}

/// Everything needed to restart a VM from a save: both disk chains, the RAM's chain of layers,
/// the image files, the memory image, the QEMU configuration and version, the guest platform,
/// and what its capabilities kept.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Manifest {
    pub(super) purpose: SnapshotPurpose,
    pub(super) disks: DiskChains,
    /// The guest RAM's layers in `memory/`, first to last.
    pub(super) ram: Vec<String>,
    /// Image files as paths relative to the VM directory.
    pub(super) image: Vec<String>,
    /// The memory image as a path relative to the VM directory.
    pub(super) memory: String,
    pub(super) config: Config,
    pub(super) qemu_version: Value,
    pub(super) platform: String,
    /// What each capability's `before_snapshot` kept for the save, which a restore gives back to
    /// its `after_resume`.
    pub(super) capabilities: CapabilityStates,
}

impl Manifest {
    /// Every file of the save, as `/`-separated paths relative to the VM directory.
    pub fn files(&self) -> impl Iterator<Item = String> + '_ {
        self.disks
            .relative()
            .chain(MemoryFiles::relative(&self.ram))
            .chain(self.image.iter().cloned())
            .chain([self.memory.clone()])
    }

    pub fn purpose(&self) -> SnapshotPurpose {
        self.purpose
    }

    /// The memory image, as a path relative to the VM directory.
    pub fn memory(&self) -> &str {
        &self.memory
    }

    /// The guest platform from the image's metadata.
    pub fn platform(&self) -> &str {
        &self.platform
    }

    /// Deletes every disk file in `directory` this save doesn't use, such as the chain a
    /// hibernation flattened.
    ///
    /// # Assumptions
    /// - No VM runs in `directory`.
    ///
    /// # Errors
    /// - File system errors while listing or removing files.
    #[instrument(skip_all)]
    pub async fn remove_unused_disks(&self, directory: &Path) -> Result<()> {
        layout::remove_unreferenced_disks(directory, &self.disks).await
    }

    /// Flattens each of the save's disk chains in `directory` into one file named with `token`,
    /// syncs them, and returns the manifest naming them. A hibernation's save is flattened once
    /// its VM is killed, so its workspace disk can be read offline and its chains stop growing.
    ///
    /// # Assumptions
    /// - No VM runs on the save's chains, and no disk file in `directory` is named with `token`
    ///   and the next number yet.
    ///
    /// # Panics
    /// - `qemu-img` or file system failures: a hibernation that can't be flattened can't be
    ///   recovered.
    pub async fn flatten(mut self, directory: &Path, token: i64) -> Self {
        async {
            let disks = DiskFiles::of(directory);
            self.disks =
                disk::flatten(&disks, &self.disks, token, disks.next_number().await?).await?;
            sync(
                directory,
                &self.disks,
                &self.ram,
                &directory.join(&self.memory),
            )
            .await
        }
        .await
        .unwrap_or_else(|error| panic!("Flattening a save never fails: {error:#}"));

        self
    }

    /// Opens the save's workspace disk in `directory` for reading without starting QEMU.
    ///
    /// # Assumptions
    /// - The save is a flattened hibernation, whose workspace chain is one raw disk, and
    ///   `directory` holds its files.
    pub(crate) fn offline_disk(&self, directory: &Path) -> OfflineDisk {
        let [raw] = self.disks.workspace.as_slice() else {
            unreachable!("a flattened hibernation's workspace chain is one raw disk");
        };

        OfflineDisk::new(DiskFiles::of(directory).file(raw))
    }
}

impl Manifest {
    /// The manifest of a save of `machine` with `disks`, taken for `purpose`, whose memory image is
    /// `memory`, relative to the VM directory, and whose capabilities kept `capabilities`.
    ///
    /// # Errors
    /// - The VM's image files can't be listed.
    async fn new(
        machine: &Machine,
        purpose: SnapshotPurpose,
        disks: DiskChains,
        memory: String,
        capabilities: CapabilityStates,
    ) -> Result<Self> {
        Ok(Self {
            purpose,
            disks,
            ram: machine.process.ram.layers().to_vec(),
            image: ImageFiles::of(&machine.directory).relative().await?,
            memory,
            config: machine.config.clone(),
            qemu_version: machine.version.clone(),
            platform: machine.platform.clone(),
            capabilities,
        })
    }
}

/// Takes a crash-consistent save of `machine` for `purpose`, switching it to new overlays. A
/// checkpoint pauses it only while disks and RAM are captured and keeps it running; a
/// hibernation leaves it stopped for the caller to kill, since its guest agent refuses to set
/// the clock while the hibernation capability has the filesystems frozen. The save's own files
/// go in `save`, a path relative to the VM directory, which it creates. `guest` is the machine's
/// guest, which its capabilities prepare for the snapshot and, after a checkpoint, resume in
/// again from `capability_provider`.
///
/// # Assumptions
/// - No earlier save used `save`.
/// - The VM's previous save, if any, is committed, as a claim commits each save before it takes
///   another: a save that merged the RAM's layers no longer names those the save before it
///   used, which this one removes.
///
/// # Panics
/// - A capability fails before the snapshot or after the resume, or QMP, migration, `qemu-img`
///   or file system failures. A VM that can't be snapshotted can't be recovered.
///
/// # Steps
/// 1. Prepare the capabilities for `purpose`, keeping their state, remove unreferenced disk
///    files and RAM layers and prepare new overlays on the current chains.
/// 2. Stop CPUs, switch both drives to the overlays, stream device state into the memory image
///    and write the RAM pages changed since the last save into a new layer. A checkpoint then
///    resumes the CPUs, sets the guest's clock and resumes the capabilities.
/// 3. Merge the RAM's layers once they have grown, and sync the frozen chains, RAM layers and
///    memory.
#[instrument(name = "snapshot", skip_all)]
pub(super) async fn snapshot(
    machine: &mut Machine,
    guest: &Guest,
    capability_provider: &CapabilityProvider,
    save: &str,
    purpose: SnapshotPurpose,
) -> Manifest {
    async {
        let capabilities = machine
            .process
            .lives
            .before_snapshot(purpose, &machine.guest_agent, guest)
            .await?;
        let (relative, memory) = begin(machine, save).await?;
        let disks = DiskFiles::of(&machine.directory);
        let frozen = machine.process.disks.clone();
        let overlays = overlays(&disks, &frozen, machine.token, disks.next_number().await?).await?;
        let ram = MemoryFiles::of(&machine.directory);
        let layer = MemoryFiles::layer(machine.token, ram.next_number().await?);

        async {
            capture(machine, &disks, overlays, &memory, &ram, layer).await?;
            match purpose {
                SnapshotPurpose::Checkpoint => machine.resume().await,
                SnapshotPurpose::Hibernate => Ok(()),
            }
        }
        .instrument(info_span!("pause"))
        .await?;
        if purpose == SnapshotPurpose::Checkpoint {
            machine
                .process
                .lives
                .after_resume(
                    capability_provider,
                    ResumeFrom::Checkpoint,
                    CapabilityStates::default(),
                    &machine.guest_agent,
                    guest,
                )
                .await?;
        }

        machine.process.ram.compact(&ram, machine.token).await?;
        sync(
            &machine.directory,
            &frozen,
            machine.process.ram.layers(),
            &memory,
        )
        .await?;
        Manifest::new(machine, purpose, frozen, relative, capabilities).await
    }
    .await
    .unwrap_or_else(|error| panic!("Snapshotting a VM never fails: {error:#}"))
}

/// Stops `machine`'s CPUs, switches both drives to `overlays`, streams device state into
/// `memory` and writes the RAM pages changed since the last save into the new `layer` in `ram`.
/// The CPUs stay stopped for the caller to restart.
async fn capture(
    machine: &mut Machine,
    disks: &DiskFiles,
    overlays: DiskChains,
    memory: &Path,
    ram: &MemoryFiles,
    layer: String,
) -> Result<()> {
    machine.stop().await?;
    migration::snapshot(&machine.qmp, disks, &overlays).await?;
    machine.process.disks = overlays;
    save_memory(&machine.qmp, memory).await?;

    machine.process.ram.save(ram, layer).await
}

/// Starts a new runtime from a save, running the guest from where it was captured, with the
/// capabilities its configuration selects launched from `capability_provider`. The caller
/// resumes them and sets the clock.
///
/// # Assumptions
/// - `directory` holds every file `manifest` lists, and no VM runs in `directory`.
/// - No disk file in `directory` is named with `token` yet.
///
/// # Errors
/// - File system and `qemu-img` failures while preparing overlays or reading RAM layers.
/// - Launch errors (see [`Machine::launch`]) or migration failures. A partly started runtime
///   is left for cleanup.
///
/// # Steps
/// 1. Create fresh overlays on the save's disk chains, and apply its RAM layers to fresh RAM.
/// 2. Launch QEMU and its capabilities paused for incoming migration and stream the saved
///    memory in.
pub(super) async fn restore(
    manifest: &Manifest,
    directory: &Path,
    token: i64,
    capability_provider: &CapabilityProvider,
    capability_handles: &CapabilityHandles,
) -> Result<Machine> {
    let directory = tokio::fs::canonicalize(directory).await?;
    let memory = directory.join(&manifest.memory);
    let disks = unpack(manifest, &directory, token).await?;
    let ram = GuestRam::load(
        manifest.config.ram_bytes(),
        &MemoryFiles::of(&directory),
        manifest.ram.clone(),
    )
    .await?;
    let machine = Machine::launch(
        manifest.config.clone(),
        directory,
        disks,
        ram,
        Some(&manifest.qemu_version),
        token,
        manifest.platform.clone(),
        capability_provider,
        capability_handles,
    )
    .await?;
    load(&machine.qmp, &memory).await?;

    Ok(machine)
}

/// The first steps of every save of `machine`: removes the disk files and RAM layers its
/// chains don't name, creates `save` in the VM directory and returns the save's memory image,
/// relative to the VM directory and as a full path.
///
/// Removing them never touches a save the workspace still points at, so a crash during the
/// save leaves the last committed one whole: a VM's chains start from the save it was built or
/// restored from, and saves only add to them, so they still name every disk file of its last
/// save. Its RAM chain is the last save's too, which is committed. What it removes are files an
/// earlier VM in the directory left, chains a hibernation flattened, and RAM layers a save
/// merged.
///
/// # Errors
/// - File system errors.
#[instrument(skip_all)]
async fn begin(machine: &Machine, save: &str) -> Result<(String, PathBuf)> {
    layout::remove_unreferenced_disks(&machine.directory, &machine.process.disks)
        .await
        .context("Remove unreferenced disk files")?;
    layout::remove_unreferenced_layers(&machine.directory, machine.process.ram.layers())
        .await
        .context("Remove unreferenced RAM layers")?;
    tokio::fs::create_dir_all(MemoryFiles::of(&machine.directory).path()).await?;
    tokio::fs::create_dir_all(machine.directory.join(save)).await?;
    let relative = layout::memory(save);
    let memory = machine.directory.join(&relative);

    Ok((relative, memory))
}

/// Makes a save's disk chains, RAM layers and memory image durable.
///
/// # Assumptions
/// - The memory image and every file in `disks` and `ram` are fully written.
///
/// # Errors
/// - File system errors while syncing.
#[instrument(name = "publish", skip_all)]
async fn sync(directory: &Path, disks: &DiskChains, ram: &[String], memory: &Path) -> Result<()> {
    let files = DiskFiles::of(directory);
    let layers = MemoryFiles::of(directory);
    let paths = disks
        .files()
        .map(|name| files.file(name))
        .chain(ram.iter().map(|name| layers.file(name)))
        .chain([memory.to_path_buf()]);
    try_join_all(paths.map(sync_file)).await?;
    sync_file(files.path()).await?;
    sync_file(layers.path()).await?;

    sync_file(
        memory
            .parent()
            .context("A memory image needs a directory")?,
    )
    .await
}

/// Prepares a new runtime in `directory` writing to fresh overlays, named with `token`, on
/// the save's disks, which stay unchanged. A runtime a stopped VM left behind is replaced.
///
/// # Assumptions
/// - `directory` holds every file `manifest` lists, and no VM runs in it.
///
/// # Errors
/// - File system or `qemu-img` failures.
#[instrument(skip_all)]
async fn unpack(manifest: &Manifest, directory: &Path, token: i64) -> Result<DiskChains> {
    let runtime = Runtime::of(directory);
    match tokio::fs::remove_dir_all(runtime.path()).await {
        Err(error) if error.kind() == ErrorKind::NotFound => {}
        removed => removed.context("Remove the previous runtime")?,
    }
    tokio::fs::create_dir(runtime.path()).await?;

    let disks = DiskFiles::of(directory);
    let number = disks.next_number().await?;
    let chains = overlays(&disks, &manifest.disks, token, number).await?;

    // A downloaded copy of the key may not keep the permissions SSH insists on.
    let identity = ImageFiles::of(directory).identity();
    if tokio::fs::try_exists(&identity).await? {
        tokio::fs::set_permissions(&identity, Permissions::from_mode(0o600)).await?;
    }

    Ok(chains)
}
