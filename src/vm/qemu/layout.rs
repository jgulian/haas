//! Where QEMU's files live inside a [`VmDirectory`], and in the guest image directory.
//!
//! ```text
//! <image dir>/                      prepared by qemu-image, shared by every VM
//!   base.qcow2                      IMAGE_DISK: OS disk the first OS chain position is flattened from
//!   seed.img                        IMAGE_SEED: cloud-init seed
//!   id_ed25519                      IMAGE_IDENTITY: SSH private key
//!   metadata.json                   IMAGE_METADATA: platform
//!
//! <state dir>/workspaces/<id>/      VmDirectory
//!   workspace.tar.gz                the workspace's uploaded archive (owned by workspaces)
//!   image/                          ImageFiles: per-VM constants, written once at spawn
//!     seed.img
//!     identity                      copy of the image's SSH key
//!   runtime/                        Runtime: the live VM's logs and host keys, never a checkpoint
//!     qemu.log
//!     serial.log
//!     known_hosts
//!   disks/                          DiskFiles: chain positions of both disks, shared by the live
//!                                   VM and the slots; a file no slot or live VM uses is removed
//!     os-<n>.qcow2                  OS disk: a flat image, or an overlay on the previous position
//!     workspace-<n>.raw             flat sparse ext4 workspace disk, labelled WORKSPACE_LABEL
//!     workspace-<n>.qcow2           workspace overlay on the previous position
//!   alt_one/                        Slot: checkpoint slot; the database names the current one
//!     memory.bin                    saved RAM and device state
//!     memory.done                   marker written when the RAM stream finishes
//!     manifest.json                 SlotHeader plus QEMU config and version
//!   alt_two/                        Slot: same shape as alt_one
//!
//! /tmp/haas-qmp-XXXXXX/             per QEMU process, removed with it
//!   qmp.sock
//!   qga.sock
//!
//! inside the guest:
//!   GUEST_WORKSPACE (/workspace)    the workspace disk, mounted by label
//! ```
#[cfg(test)]
mod tests;

use std::{
    collections::HashSet,
    io::ErrorKind,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};

use crate::vm::{CheckpointHeader, CheckpointSlot, SlotFiles, VmDirectory};

pub(super) const WORKSPACE_LABEL: &str = "workspace";

pub(super) const IMAGE_DISK: &str = "base.qcow2";

pub(super) const IMAGE_SEED: &str = "seed.img";

pub(super) const IMAGE_IDENTITY: &str = "id_ed25519";

/// Disk names, used both as file-name prefixes in `disks/` and as QEMU drive IDs.
pub(super) const OS_DISK: &str = "os";

pub(super) const WORKSPACE_DISK: &str = "workspace";

/// Each disk's chain of file names in `disks/`, base first; the last one is the top.
///
/// # Assumptions
/// - Neither chain is ever empty.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct DiskChains {
    pub(super) os: Vec<String>,
    pub(super) workspace: Vec<String>,
}

impl DiskChains {
    fn files(&self) -> impl Iterator<Item = &String> {
        self.os.iter().chain(&self.workspace)
    }
}

/// The part of a slot's manifest that identifies its checkpoint and the disk files it holds.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct SlotHeader {
    #[serde(flatten)]
    pub(super) checkpoint: CheckpointHeader,
    pub(super) disks: DiskChains,
}

/// The live VM's logs and host keys inside `runtime/`.
pub(super) struct Runtime {
    path: PathBuf,
}

impl Runtime {
    pub(super) fn of(directory: &VmDirectory) -> Self {
        Self {
            path: directory.runtime().path().to_path_buf(),
        }
    }

    pub(super) fn qemu_log(&self) -> PathBuf {
        self.path.join("qemu.log")
    }

    pub(super) fn serial_log(&self) -> PathBuf {
        self.path.join("serial.log")
    }

    pub(super) fn known_hosts(&self) -> PathBuf {
        self.path.join("known_hosts")
    }
}

/// Per-VM constants written once at spawn and shared by every checkpoint.
pub(super) struct ImageFiles {
    path: PathBuf,
}

impl ImageFiles {
    pub(super) fn of(directory: &VmDirectory) -> Self {
        Self {
            path: directory.path().join("image"),
        }
    }

    pub(super) fn path(&self) -> &Path {
        &self.path
    }

    pub(super) fn seed(&self) -> PathBuf {
        self.path.join(IMAGE_SEED)
    }

    pub(super) fn identity(&self) -> PathBuf {
        self.path.join("identity")
    }
}

/// Chain positions of the OS and workspace disks, named `<disk>-<number>.<format>`.
#[derive(Clone, Debug)]
pub(super) struct DiskFiles {
    path: PathBuf,
}

impl DiskFiles {
    pub(super) fn of(directory: &VmDirectory) -> Self {
        Self {
            path: directory.path().join("disks"),
        }
    }

    pub(super) fn path(&self) -> &Path {
        &self.path
    }

    pub(super) fn file(&self, name: &str) -> PathBuf {
        self.path.join(name)
    }

    /// An OS disk position, flat or overlay; both are qcow2.
    pub(super) fn os(number: u64) -> String {
        format!("{OS_DISK}-{number}.qcow2")
    }

    pub(super) fn flat_workspace(number: u64) -> String {
        format!("{WORKSPACE_DISK}-{number}.raw")
    }

    pub(super) fn workspace_overlay(number: u64) -> String {
        format!("{WORKSPACE_DISK}-{number}.qcow2")
    }

    /// A number above every existing position's, so new files never collide with old ones.
    pub(super) async fn next_number(&self) -> Result<u64> {
        let mut entries = tokio::fs::read_dir(&self.path).await?;
        let mut highest = 0;
        while let Some(entry) = entries.next_entry().await? {
            let number = entry
                .file_name()
                .to_str()
                .and_then(|name| name.split_once('-'))
                .and_then(|(_, rest)| rest.split_once('.'))
                .and_then(|(number, _)| number.parse().ok());
            highest = highest.max(number.unwrap_or(0));
        }

        Ok(highest + 1)
    }
}

/// QEMU's view of one checkpoint slot; its disks are chain positions in `disks/`.
pub(super) struct Slot {
    files: SlotFiles,
    disks: DiskFiles,
}

impl Slot {
    pub(super) fn of(directory: &VmDirectory, slot: CheckpointSlot) -> Self {
        Self::from_files(&directory.slot(slot))
    }

    pub(super) fn from_files(files: &SlotFiles) -> Self {
        Self {
            files: files.clone(),
            disks: DiskFiles::of(files.directory()),
        }
    }

    pub(super) fn path(&self) -> &Path {
        self.files.path()
    }

    pub(super) fn disks(&self) -> &DiskFiles {
        &self.disks
    }

    pub(super) fn memory(&self) -> PathBuf {
        self.files.memory()
    }

    pub(super) fn memory_done(&self) -> PathBuf {
        self.files.path().join("memory.done")
    }

    pub(super) fn manifest(&self) -> PathBuf {
        self.files.manifest()
    }

    pub(super) async fn header(&self) -> Result<SlotHeader> {
        let manifest = self.manifest();
        let bytes = tokio::fs::read(&manifest)
            .await
            .with_context(|| format!("Read checkpoint manifest {}", manifest.display()))?;

        serde_json::from_slice(&bytes)
            .with_context(|| format!("Parse checkpoint manifest {}", manifest.display()))
    }

    /// Fails unless every disk file the slot's manifest names exists.
    pub(super) async fn verify_disks(&self) -> Result<()> {
        let header = self.header().await?;
        for file in header.disks.files().map(|name| self.disks.file(name)) {
            ensure!(
                tokio::fs::try_exists(&file).await?,
                "Checkpoint {} is missing {}",
                self.path().display(),
                file.display()
            );
        }

        Ok(())
    }
}

/// QEMU's format name for a disk file in `disks/`.
pub(super) fn disk_format(name: &str) -> &'static str {
    if name.ends_with(".raw") {
        "raw"
    } else {
        "qcow2"
    }
}

/// Deletes every disk file that neither slot's manifest nor the `live` chains name.
///
/// # Assumptions
/// - `live` names the chains a running VM writes to, or no VM is running.
///
/// # Errors
/// - A slot's manifest cannot be read or parsed; nothing is deleted.
/// - File system errors while listing or removing files.
pub(super) async fn remove_unreferenced_disks(
    directory: &VmDirectory,
    live: Option<&DiskChains>,
) -> Result<()> {
    let mut referenced: HashSet<String> = live
        .map(|live| live.files().cloned().collect())
        .unwrap_or_default();
    for slot in [CheckpointSlot::One, CheckpointSlot::Two] {
        let slot = Slot::of(directory, slot);
        if tokio::fs::try_exists(slot.manifest()).await? {
            referenced.extend(slot.header().await?.disks.files().cloned());
        }
    }

    let disks = DiskFiles::of(directory);
    let mut entries = match tokio::fs::read_dir(disks.path()).await {
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
        entries => entries?,
    };
    while let Some(entry) = entries.next_entry().await? {
        let name = entry.file_name();
        let referenced = name.to_str().is_some_and(|name| referenced.contains(name));
        if !referenced && entry.file_type().await?.is_file() {
            tokio::fs::remove_file(entry.path())
                .await
                .with_context(|| format!("Remove disk file {}", entry.path().display()))?;
        }
    }

    Ok(())
}
