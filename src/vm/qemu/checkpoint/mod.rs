//! Saves of a running [`Machine`]: persisting, hibernating and restoring one, the manifest
//! naming a save's files, and making those files durable.
//!
//! A save is the files its [`Manifest`] lists. Each file is complete and synced before persist
//! or hibernate returns the manifest, and is never modified again. Start at [`persist`].
mod migration;

use std::{
    fs::Permissions,
    io::ErrorKind,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, ensure};
use futures_util::future::try_join_all;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tracing::{Instrument, info_span, instrument};

use self::migration::{load, save_memory, snapshot};
use super::{
    super::fs::sync_file,
    config::Config,
    control::Guest,
    disk::{self, OfflineDisk, overlays},
    layout::{self, DiskChains, DiskFiles, ImageFiles, Runtime},
    machine::Machine,
};
use crate::capabilities::{CapabilityHandles, CapabilityProvider};

/// How a save was taken: `Persist` keeps the VM running and its disks crash-consistent;
/// `Hibernate` stops it with flat disks and frozen filesystems, which a restore thaws.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckpointKind {
    Persist,
    Hibernate,
}

/// Everything needed to restart a VM from a save: both disk chains, the image files, the
/// memory image, the QEMU configuration and version, and the guest platform.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Manifest {
    pub(super) kind: CheckpointKind,
    pub(super) disks: DiskChains,
    /// Image files as paths relative to the VM directory.
    pub(super) image: Vec<String>,
    /// The memory image as a path relative to the VM directory.
    pub(super) memory: String,
    pub(super) config: Config,
    pub(super) qemu_version: Value,
    pub(super) platform: String,
}

impl Manifest {
    /// Every file of the save, as `/`-separated paths relative to the VM directory.
    pub fn files(&self) -> impl Iterator<Item = String> + '_ {
        self.disks
            .relative()
            .chain(self.image.iter().cloned())
            .chain([self.memory.clone()])
    }

    pub fn kind(&self) -> CheckpointKind {
        self.kind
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

    /// Opens the save's workspace disk in `directory` for reading without starting QEMU.
    ///
    /// # Assumptions
    /// - The save is a hibernation, which flattens the workspace chain into one raw disk, and
    ///   `directory` holds its files.
    pub(crate) fn offline_disk(&self, directory: &Path) -> OfflineDisk {
        let [raw] = self.disks.workspace.as_slice() else {
            unreachable!("hibernation flattens the workspace chain into one raw disk");
        };

        OfflineDisk::new(DiskFiles::of(directory).file(raw))
    }
}

impl Manifest {
    /// The manifest of a save of `machine` with `disks`, taken as `kind`, whose memory image is
    /// `memory`, relative to the VM directory.
    ///
    /// # Errors
    /// - The VM's image files can't be listed.
    async fn new(
        machine: &Machine,
        kind: CheckpointKind,
        disks: DiskChains,
        memory: String,
    ) -> Result<Self> {
        Ok(Self {
            kind,
            disks,
            image: ImageFiles::of(&machine.directory).relative().await?,
            memory,
            config: machine.config.clone(),
            qemu_version: machine.version.clone(),
            platform: machine.platform.clone(),
        })
    }
}

/// Takes a crash-consistent save of `machine`, pausing only while disks and RAM are captured,
/// and keeps it running on new overlays. The save's own files go in `save`, a path relative to
/// the VM directory, which it creates. `guest` is the machine's guest, which its capabilities
/// unplug from and plug into again from `capability_provider`.
///
/// # Assumptions
/// - No earlier save used `save`.
///
/// # Errors
/// - A capability fails to unplug or plug, or QMP, migration, `qemu-img` or file system
///   failures. The guest is always resumed and its capabilities plugged again; a failure to
///   resume or plug is attached. `save` may hold a partial memory image.
///
/// # Steps
/// 1. Unplug the capabilities, remove unreferenced disk files and prepare new overlays on the
///    current chains.
/// 2. Stop CPUs, switch both drives to the overlays, stream RAM into the memory image, resume
///    and set the guest's clock.
/// 3. Plug the capabilities again, then sync the frozen chains and memory.
#[instrument(name = "persist", skip_all)]
pub(super) async fn persist(
    machine: &mut Machine,
    guest: &Guest,
    capability_provider: &CapabilityProvider,
    save: &str,
) -> Result<Manifest> {
    let captured = async {
        machine.process.lives.unplug(&machine.qmp, guest).await?;
        let (relative, memory) = begin(machine, save).await?;
        let disks = DiskFiles::of(&machine.directory);
        let frozen = machine.process.disks.clone();
        let overlays = overlays(&disks, &frozen, machine.token, disks.next_number().await?).await?;

        let (saved, resumed) = async {
            let saved = capture(machine, &disks, overlays, &memory).await;
            let resumed = machine.resume(false).await;

            (saved, resumed)
        }
        .instrument(info_span!("pause"))
        .await;
        finish(saved, resumed, "resume source")?;

        anyhow::Ok((relative, memory, frozen))
    }
    .await;
    let plugged = machine
        .process
        .lives
        .plug(capability_provider, &machine.qmp, guest)
        .await;
    let (relative, memory, frozen) = finish(captured, plugged, "plug capabilities")?;

    sync(&machine.directory, &frozen, &memory).await?;
    Manifest::new(machine, CheckpointKind::Persist, frozen, relative).await
}

/// Stops `machine`'s CPUs, switches both drives to `overlays` and streams RAM into `memory`.
/// The CPUs stay stopped for the caller to restart.
async fn capture(
    machine: &mut Machine,
    disks: &DiskFiles,
    overlays: DiskChains,
    memory: &Path,
) -> Result<()> {
    machine.stop().await?;
    snapshot(&machine.qmp, disks, &overlays).await?;
    machine.process.disks = overlays;

    save_memory(&machine.qmp, memory).await
}

/// Takes a flat-disk save of `machine` and leaves its guest stopped and frozen, with its
/// capabilities unplugged, for `kill`. The save's own files go in `save`, as for [`persist`].
/// `guest` is synced first.
///
/// # Assumptions
/// - No earlier save used `save`.
/// - The guest agent is running; the image starts it before SSH becomes ready.
///
/// # Errors
/// - A capability fails to unplug, or guest `sync`, guest agent, QMP, migration, `qemu-img`
///   or file system failures. The guest is resumed and thawed, and its capabilities plugged
///   again from `capability_provider`; a failure to resume or plug is attached. `save` may hold a partial
///   memory image.
///
/// # Steps
/// 1. Unplug the capabilities, sync the guest, freeze its filesystems and stop CPUs.
/// 2. Stream RAM into the memory image and flatten both disk chains.
/// 3. Sync the flat disks and memory.
#[instrument(name = "hibernate", skip_all)]
pub(super) async fn hibernate(
    machine: &mut Machine,
    guest: &Guest,
    capability_provider: &CapabilityProvider,
    save: &str,
) -> Result<Manifest> {
    let saved = async {
        machine.process.lives.unplug(&machine.qmp, guest).await?;
        let (relative, memory) = begin(machine, save).await?;
        let synced = guest
            .exec_with_input("sync", &[], None)
            .instrument(info_span!("guest_sync"))
            .await?;
        ensure!(synced.success(), "guest sync failed: {}", synced.stderr);

        let frozen = async {
            machine
                .guest_agent
                .freeze()
                .instrument(info_span!("fsfreeze"))
                .await?;
            machine.stop().await?;
            save_memory(&machine.qmp, &memory).await?;
            let disks = DiskFiles::of(&machine.directory);
            let flat = disk::flatten(
                &disks,
                &machine.process.disks,
                machine.token,
                disks.next_number().await?,
            )
            .await?;
            sync(&machine.directory, &flat, &memory).await?;

            Manifest::new(machine, CheckpointKind::Hibernate, flat, relative).await
        }
        .await;
        if frozen.is_err() {
            let resumed = machine.resume(true).await;
            return finish(frozen, resumed, "resume source");
        }

        frozen
    }
    .await;
    if saved.is_err() {
        let plugged = machine
            .process
            .lives
            .plug(capability_provider, &machine.qmp, guest)
            .await;
        return finish(saved, plugged, "plug capabilities");
    }

    saved
}

/// Starts a new runtime from a save, resuming the guest where it was captured, with the
/// capabilities its configuration selects launched from `capability_provider`. They are plugged once the
/// guest answers, by [`super::Qemu::wait_until_ready`].
///
/// # Assumptions
/// - `directory` holds every file `manifest` lists, and no VM runs in `directory`.
/// - No disk file in `directory` is named with `token` yet.
///
/// # Errors
/// - File system and `qemu-img` failures while preparing overlays.
/// - Launch errors (see [`Machine::launch`]), migration failures, or a guest agent that does
///   not thaw after a hibernation or set the clock. A partly started runtime is left for
///   cleanup.
///
/// # Steps
/// 1. Create fresh overlays on the save's disk chains.
/// 2. Launch QEMU and its capabilities paused for incoming migration and stream the saved
///    memory in.
/// 3. Thaw guest filesystems if the save is a hibernation.
/// 4. Set the guest's clock, which resumes at the time of the save.
pub(super) async fn restore(
    manifest: Manifest,
    directory: &Path,
    token: i64,
    capability_provider: &CapabilityProvider,
    capability_handles: &CapabilityHandles,
) -> Result<Machine> {
    let directory = tokio::fs::canonicalize(directory).await?;
    let memory = directory.join(&manifest.memory);
    let disks = unpack(&manifest, &directory, token).await?;
    let machine = Machine::launch(
        manifest.config,
        directory,
        disks,
        Some(&manifest.qemu_version),
        token,
        manifest.platform,
        capability_provider,
        capability_handles,
    )
    .await?;
    load(&machine.qmp, &memory).await?;

    if manifest.kind == CheckpointKind::Hibernate {
        machine
            .guest_agent
            .thaw()
            .instrument(info_span!("thaw"))
            .await?;
    }
    machine.set_clock().await?;

    Ok(machine)
}

/// The first steps of every save of `machine`: removes the disk files its chains don't name,
/// creates `save` in the VM directory and returns the save's memory image, relative to the VM
/// directory and as a full path.
///
/// Removing them never touches a save the workspace still points at, so a crash during the
/// save leaves the last committed one whole: a VM's chains start from the save it was built or
/// restored from, and saves only add to them, so they still name every disk file of its last
/// save. What it removes are files an earlier VM in the directory left, and chains a
/// hibernation flattened.
///
/// # Errors
/// - File system errors.
#[instrument(skip_all)]
async fn begin(machine: &Machine, save: &str) -> Result<(String, PathBuf)> {
    layout::remove_unreferenced_disks(&machine.directory, &machine.process.disks)
        .await
        .context("Remove unreferenced disk files")?;
    tokio::fs::create_dir_all(machine.directory.join(save)).await?;
    let relative = layout::memory(save);
    let memory = machine.directory.join(&relative);

    Ok((relative, memory))
}

/// Returns the capture's error, or else the error of `cleanup`, the step that follows it
/// either way, such as resuming the source, which `step` names; a cleanup failure is attached
/// to a capture one.
fn finish<T>(saved: Result<T>, cleanup: Result<()>, step: &str) -> Result<T> {
    match (saved, cleanup) {
        (Err(error), Err(failed)) => Err(error.context(format!(
            "failed to {step} after checkpoint attempt: {failed:#}"
        ))),
        (Err(error), Ok(())) => Err(error),
        (Ok(saved), cleanup) => cleanup
            .with_context(|| format!("failed to {step} after checkpoint"))
            .map(|()| saved),
    }
}

/// Makes a save's disk chains and memory image durable.
///
/// # Assumptions
/// - The memory image and every file in `disks` are fully written.
///
/// # Errors
/// - File system errors while syncing.
#[instrument(name = "publish", skip_all)]
async fn sync(directory: &Path, disks: &DiskChains, memory: &Path) -> Result<()> {
    let files = DiskFiles::of(directory);
    let paths = disks
        .files()
        .map(|name| files.file(name))
        .chain([memory.to_path_buf()]);
    try_join_all(paths.map(sync_file)).await?;
    sync_file(files.path()).await?;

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
