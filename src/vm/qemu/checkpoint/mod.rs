//! Saves: their manifest, making their files durable, and preparing a restore from one.
//!
//! A save is the files its [`Manifest`] lists. Each file is complete and synced before persist
//! or hibernate returns the manifest, and is never modified again.
mod migration;

use std::{fs::Permissions, io::ErrorKind, os::unix::fs::PermissionsExt, path::Path};

use anyhow::{Context, Result};
use futures_util::future::try_join_all;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tracing::instrument;

use super::{
    super::fs::sync_file,
    config::Config,
    disk::{OfflineDisk, overlays},
    layout::{self, DiskChains, DiskFiles, ImageFiles, Runtime},
};

pub(super) use migration::{load, save_memory, snapshot};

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
    pub async fn remove_unused_disks(&self, directory: &Path) -> Result<()> {
        layout::remove_unreferenced_disks(directory, &self.disks).await
    }

    /// Opens the save's workspace disk in `directory` for reading without starting QEMU.
    ///
    /// # Assumptions
    /// - The save is a hibernation, which flattens the workspace chain into one raw disk, and
    ///   `directory` holds its files.
    pub fn offline_disk(&self, directory: &Path) -> OfflineDisk {
        let [raw] = self.disks.workspace.as_slice() else {
            unreachable!("hibernation flattens the workspace chain into one raw disk");
        };

        OfflineDisk::new(DiskFiles::of(directory).file(raw))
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
pub(super) async fn sync(directory: &Path, disks: &DiskChains, memory: &Path) -> Result<()> {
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
pub(super) async fn unpack(
    manifest: &mut Manifest,
    directory: &Path,
    token: i64,
) -> Result<DiskChains> {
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
        manifest.config.ssh.identity_file = Some(identity);
    }

    Ok(chains)
}
