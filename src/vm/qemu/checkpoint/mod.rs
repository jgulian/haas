//! Checkpoint slots: their manifest, durable commit and unpacking for restore.
//!
//! A slot is valid exactly when its manifest exists; everything else in it is written
//! and synced first.
mod migration;

use anyhow::{Context, Result, ensure};
use futures_util::future::try_join_all;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tracing::instrument;

use super::{
    super::fs::sync_file,
    config::Config,
    disk::overlays,
    layout::{DiskChains, DiskFiles, ImageFiles, Slot, SlotHeader},
};
use crate::vm::VmDirectory;

pub(super) use migration::{load, save_memory, snapshot};

/// Everything needed to restart a VM from a slot, stored as the slot's `manifest.json`.
#[derive(Serialize, Deserialize)]
pub(super) struct Manifest {
    #[serde(flatten)]
    pub(super) header: SlotHeader,
    pub(super) config: Config,
    pub(super) qemu_version: Value,
}

/// Makes the checkpoint's disk chains, RAM and manifest durable, writing the manifest last.
///
/// # Assumptions
/// - The slot's memory and every file in `manifest.header.disks` are fully written.
///
/// # Errors
/// - File system errors while syncing or writing.
#[instrument(name = "publish", skip_all)]
pub(super) async fn commit(
    manifest: &Manifest,
    directory: &VmDirectory,
    slot: &Slot,
) -> Result<()> {
    let disks = slot.disks();
    let chains = &manifest.header.disks;
    let files = chains
        .os
        .iter()
        .chain(&chains.workspace)
        .map(|name| disks.file(name))
        .chain([slot.memory()]);
    try_join_all(files.map(sync_file)).await?;
    sync_file(disks.path()).await?;

    tokio::fs::write(slot.manifest(), serde_json::to_vec_pretty(manifest)?).await?;
    sync_file(slot.manifest()).await?;
    sync_file(slot.path()).await?;

    sync_file(directory.path()).await
}

/// Prepares a new runtime writing to fresh overlays on the slot's disks; the slot stays unchanged.
///
/// # Assumptions
/// - The slot holds a complete checkpoint written by this backend, and no runtime exists.
///
/// # Errors
/// - The manifest's network attachment does not match `attached`.
/// - File system or `qemu-img` failures.
#[instrument(skip_all)]
pub(super) async fn unpack(
    directory: &VmDirectory,
    slot: &Slot,
    attached: bool,
) -> Result<(Manifest, DiskChains)> {
    let mut manifest: Manifest = serde_json::from_slice(
        &tokio::fs::read(slot.manifest())
            .await
            .context("Read checkpoint manifest")?,
    )?;
    ensure!(
        manifest.config.socket_network == attached,
        "Checkpoint network attachment does not match; socket checkpoints require an attachment"
    );
    tokio::fs::create_dir(directory.runtime().path()).await?;
    let disks = DiskFiles::of(directory);
    let number = disks.next_number().await?;
    let chains = overlays(&disks, &manifest.header.disks, number).await?;

    let identity = ImageFiles::of(directory).identity();
    if tokio::fs::try_exists(&identity).await? {
        manifest.config.ssh.identity_file = Some(identity);
    }

    Ok((manifest, chains))
}
