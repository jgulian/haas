//! Where QEMU's files live inside a VM directory, and in the guest image directory.
//!
//! ```text
//! <image dir>/                      built by `VmImageCache`, shared by every VM
//!   base.qcow2                      IMAGE_DISK: OS disk the first OS chain position is copied from
//!   seed.img                        IMAGE_SEED: cloud-init seed
//!   id_ed25519                      IMAGE_IDENTITY: SSH private key
//!
//! <VM directory>/                   chosen by the caller; successive VMs of one workspace may
//!                                   share it, since every disk file they create carries a token
//!   image/                          ImageFiles: per-VM constants, written once at spawn
//!     seed.img
//!     id_ed25519                    copy of the image's SSH key
//!   runtime/                        Runtime: the live VM's host keys, never saved
//!     known_hosts
//!   logs/                           Logs: every QEMU process's logs, kept across relaunches
//!     qemu-<n>.log                  QEMU's stderr, from the n-th process started here
//!     serial-<n>.log                the guest's serial console, from the same process
//!   disks/                          DiskFiles: chain positions of both disks; a snapshot
//!                                   removes every file the live chains don't name
//!     os-<token>-<n>.qcow2          OS disk: a flat image, or an overlay on the previous position
//!     workspace-<token>-<n>.raw     flat sparse ext4 workspace disk, labelled WORKSPACE_LABEL
//!     workspace-<token>-<n>.qcow2   workspace overlay on the previous position
//!
//!   memory/                         MemoryFiles: layers of the guest's RAM; a snapshot removes
//!                                   every file the live RAM chain doesn't name
//!     ram-<token>-<n>.layer         the RAM pages that changed since the layer before it
//!
//!   <save>/                         chosen by the caller of a snapshot, one per save
//!     memory.bin                    MEMORY: device state and the small RAM regions outside
//!                                   the guest's RAM, beside a `.done` marker while it is
//!                                   written
//!
//! /tmp/haas-qmp-XXXXXX/             per QEMU process, removed with it
//!   qmp.sock
//!   qga.sock
//!
//! inside the guest:
//!   GUEST_WORKSPACE (/workspace)    the workspace disk, mounted by label
//! ```
//!
//! A save is the files its manifest lists: the chain positions, the RAM layers, the image files
//! and the memory image, named by their paths relative to the VM directory.
#[cfg(test)]
mod tests;

use std::{
    collections::HashSet,
    io::ErrorKind,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

pub(super) const WORKSPACE_LABEL: &str = "workspace";

pub(super) const IMAGE_DISK: &str = "base.qcow2";

pub(super) const IMAGE_SEED: &str = "seed.img";

pub(super) const IMAGE_IDENTITY: &str = "id_ed25519";

const MEMORY: &str = "memory.bin";

/// Disk names, used both as file-name prefixes in `disks/` and as QEMU drive IDs.
pub(super) const OS_DISK: &str = "os";

pub(super) const WORKSPACE_DISK: &str = "workspace";

const IMAGE_DIRECTORY: &str = "image";

const DISK_DIRECTORY: &str = "disks";

const LOG_DIRECTORY: &str = "logs";

const MEMORY_DIRECTORY: &str = "memory";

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
    pub(super) fn files(&self) -> impl Iterator<Item = &String> {
        self.os.iter().chain(&self.workspace)
    }

    /// Each chain file's path relative to the VM directory.
    pub(super) fn relative(&self) -> impl Iterator<Item = String> {
        self.files().map(|name| format!("{DISK_DIRECTORY}/{name}"))
    }
}

/// The live VM's host keys inside `runtime/`.
pub(super) struct Runtime {
    path: PathBuf,
}

impl Runtime {
    pub(super) fn of(directory: &Path) -> Self {
        Self {
            path: directory.join("runtime"),
        }
    }

    pub(super) fn path(&self) -> &Path {
        &self.path
    }

    pub(super) fn known_hosts(&self) -> PathBuf {
        self.path.join("known_hosts")
    }
}

/// Every QEMU process's logs inside `logs/`, numbered in the order the processes started. A
/// restore replaces `runtime/` but never this, so a VM that died leaves its logs for whoever
/// looks next.
pub(super) struct Logs {
    path: PathBuf,
}

impl Logs {
    pub(super) fn of(directory: &Path) -> Self {
        Self {
            path: directory.join(LOG_DIRECTORY),
        }
    }

    /// QEMU's stderr, from process `number`.
    pub(super) fn qemu(&self, number: u64) -> PathBuf {
        self.path.join(format!("qemu-{number}.log"))
    }

    /// The guest's serial console, from process `number`.
    pub(super) fn serial(&self, number: u64) -> PathBuf {
        self.path.join(format!("serial-{number}.log"))
    }

    /// Creates the directory if needed and returns a number above every existing log's, so a
    /// new process never overwrites an earlier one's logs.
    ///
    /// # Errors
    /// - The directory can't be created or listed.
    pub(super) fn next_number(&self) -> Result<u64> {
        std::fs::create_dir_all(&self.path)?;
        let mut highest = 0;
        for entry in std::fs::read_dir(&self.path)? {
            let number = entry?
                .file_name()
                .to_str()
                .and_then(|name| name.strip_suffix(".log"))
                .and_then(|stem| stem.rsplit_once('-'))
                .and_then(|(_, number)| number.parse().ok());
            highest = highest.max(number.unwrap_or(0));
        }

        Ok(highest + 1)
    }
}

/// Per-VM constants written once at spawn and part of every save.
pub(super) struct ImageFiles {
    path: PathBuf,
}

impl ImageFiles {
    pub(super) fn of(directory: &Path) -> Self {
        Self {
            path: directory.join(IMAGE_DIRECTORY),
        }
    }

    pub(super) fn path(&self) -> &Path {
        &self.path
    }

    pub(super) fn seed(&self) -> PathBuf {
        self.path.join(IMAGE_SEED)
    }

    pub(super) fn identity(&self) -> PathBuf {
        self.path.join(IMAGE_IDENTITY)
    }

    /// Every image file's path relative to the VM directory, sorted.
    ///
    /// # Errors
    /// - The directory can't be listed.
    pub(super) async fn relative(&self) -> Result<Vec<String>> {
        let mut entries = tokio::fs::read_dir(&self.path).await?;
        let mut names = Vec::new();
        while let Some(entry) = entries.next_entry().await? {
            let name = entry.file_name();
            let name = name.to_str().context("Image file names are UTF-8")?;
            names.push(format!("{IMAGE_DIRECTORY}/{name}"));
        }
        names.sort();

        Ok(names)
    }
}

/// The memory image of the save in `save`, both relative to the VM directory.
pub(super) fn memory(save: &str) -> String {
    format!("{save}/{MEMORY}")
}

/// Chain positions of the OS and workspace disks, named `<disk>-<token>-<number>.<format>`.
#[derive(Clone, Debug)]
pub(super) struct DiskFiles {
    path: PathBuf,
}

impl DiskFiles {
    pub(super) fn of(directory: &Path) -> Self {
        Self {
            path: directory.join(DISK_DIRECTORY),
        }
    }

    pub(super) fn path(&self) -> &Path {
        &self.path
    }

    pub(super) fn file(&self, name: &str) -> PathBuf {
        self.path.join(name)
    }

    /// An OS disk position, flat or overlay; both are qcow2.
    pub(super) fn os(token: i64, number: u64) -> String {
        format!("{OS_DISK}-{token}-{number}.qcow2")
    }

    pub(super) fn flat_workspace(token: i64, number: u64) -> String {
        format!("{WORKSPACE_DISK}-{token}-{number}.raw")
    }

    pub(super) fn workspace_overlay(token: i64, number: u64) -> String {
        format!("{WORKSPACE_DISK}-{token}-{number}.qcow2")
    }

    /// A number above every existing position's, so new files never collide with old ones.
    pub(super) async fn next_number(&self) -> Result<u64> {
        next_number(&self.path).await
    }
}

/// The guest RAM's layers inside `memory/`, named `ram-<token>-<number>.layer`.
#[derive(Clone, Debug)]
pub(super) struct MemoryFiles {
    path: PathBuf,
}

impl MemoryFiles {
    pub(super) fn of(directory: &Path) -> Self {
        Self {
            path: directory.join(MEMORY_DIRECTORY),
        }
    }

    pub(super) fn path(&self) -> &Path {
        &self.path
    }

    pub(super) fn file(&self, name: &str) -> PathBuf {
        self.path.join(name)
    }

    pub(super) fn layer(token: i64, number: u64) -> String {
        format!("ram-{token}-{number}.layer")
    }

    /// Each of `layers`' paths relative to the VM directory.
    pub(super) fn relative(layers: &[String]) -> impl Iterator<Item = String> {
        layers
            .iter()
            .map(|name| format!("{MEMORY_DIRECTORY}/{name}"))
    }

    /// A number above every existing layer's, so a new layer never collides with an old one.
    pub(super) async fn next_number(&self) -> Result<u64> {
        next_number(&self.path).await
    }
}

/// A number above that of every file in `path` named `<stem>-<number>.<extension>`.
async fn next_number(path: &Path) -> Result<u64> {
    let mut entries = tokio::fs::read_dir(path).await?;
    let mut highest = 0;
    while let Some(entry) = entries.next_entry().await? {
        let number = entry
            .file_name()
            .to_str()
            .and_then(|name| name.rsplit_once('.'))
            .and_then(|(stem, _)| stem.rsplit_once('-'))
            .and_then(|(_, number)| number.parse().ok());
        highest = highest.max(number.unwrap_or(0));
    }

    Ok(highest + 1)
}

/// QEMU's format name for a disk file in `disks/`.
pub(super) fn disk_format(name: &str) -> &'static str {
    if name.ends_with(".raw") {
        "raw"
    } else {
        "qcow2"
    }
}

/// Deletes every disk file the `live` chains don't name.
///
/// # Errors
/// - File system errors while listing or removing files.
pub(super) async fn remove_unreferenced_disks(directory: &Path, live: &DiskChains) -> Result<()> {
    remove_unreferenced(DiskFiles::of(directory).path(), live.files()).await
}

/// Deletes every RAM layer the `live` chain doesn't name.
///
/// # Errors
/// - File system errors while listing or removing files.
pub(super) async fn remove_unreferenced_layers(directory: &Path, live: &[String]) -> Result<()> {
    remove_unreferenced(MemoryFiles::of(directory).path(), live.iter()).await
}

/// Deletes every file directly in `path` that `referenced` doesn't name; a missing `path` holds
/// none.
async fn remove_unreferenced<'a>(
    path: &Path,
    referenced: impl Iterator<Item = &'a String>,
) -> Result<()> {
    let referenced: HashSet<&str> = referenced.map(String::as_str).collect();
    let mut entries = match tokio::fs::read_dir(path).await {
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
        entries => entries?,
    };
    while let Some(entry) = entries.next_entry().await? {
        let name = entry.file_name();
        let referenced = name.to_str().is_some_and(|name| referenced.contains(name));
        if !referenced && entry.file_type().await?.is_file() {
            tokio::fs::remove_file(entry.path())
                .await
                .with_context(|| format!("Remove {}", entry.path().display()))?;
        }
    }

    Ok(())
}
