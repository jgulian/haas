//! Where workspace files live, on the host and inside the guest.
//!
//! ```text
//! <image dir>/                      prepared by qemu-image, shared by every VM
//!   base.qcow2                      IMAGE_DISK: OS disk the first OS chain position is flattened from
//!   seed.img                        IMAGE_SEED: cloud-init seed
//!   id_ed25519                      IMAGE_IDENTITY: SSH private key
//!   metadata.json                   IMAGE_METADATA: platform
//!
//! <state dir>/workspaces/<id>/      VmDirectory
//!   workspace.tar.gz                uploaded archive the workspace disk is built from
//!   image/                          ImageFiles: per-VM constants, written once at spawn
//!     seed.img
//!     identity                      copy of the image's SSH key
//!   runtime/                        RuntimeFiles: the live VM's logs and host keys, never a checkpoint
//!     qemu.log
//!     serial.log
//!     known_hosts
//!   disks/                          DiskFiles: chain positions of both disks, shared by the live
//!                                   VM and the slots; a file no slot or live VM uses is removed
//!     os-<n>.qcow2                  OS disk: a flat image, or an overlay on the previous position
//!     workspace-<n>.raw             flat sparse ext4 workspace disk, labelled WORKSPACE_LABEL
//!     workspace-<n>.qcow2           workspace overlay on the previous position
//!   alt_one/                        SlotFiles: checkpoint slot; the database names the current one
//!     memory.bin                    saved RAM and device state
//!     memory.done                   marker written when the RAM stream finishes
//!     manifest.json                 kind, generation, each disk's chain, QEMU config and version
//!   alt_two/                        SlotFiles: same shape as alt_one
//!
//! /tmp/haas-qmp-XXXXXX/             per QEMU process, removed with it
//!   qmp.sock
//!   qga.sock
//!
//! inside the guest:
//!   GUEST_WORKSPACE (/workspace)    the workspace disk, mounted by label
//! ```
use std::{
    collections::HashSet,
    io::ErrorKind,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};

pub(crate) const GUEST_WORKSPACE: &str = "/workspace";

pub(crate) const WORKSPACE_LABEL: &str = "workspace";

pub(crate) const IMAGE_DISK: &str = "base.qcow2";

pub(crate) const IMAGE_SEED: &str = "seed.img";

pub(crate) const IMAGE_IDENTITY: &str = "id_ed25519";

pub(crate) const IMAGE_METADATA: &str = "metadata.json";

/// Disk names, used both as file-name prefixes in `disks/` and as QEMU drive IDs.
pub(crate) const OS_DISK: &str = "os";

pub(crate) const WORKSPACE_DISK: &str = "workspace";

/// One of a VM's two checkpoint slots; the database records which one is current.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CheckpointSlot {
    One,
    Two,
}

impl CheckpointSlot {
    pub(crate) fn other(self) -> Self {
        match self {
            Self::One => Self::Two,
            Self::Two => Self::One,
        }
    }

    fn directory(self) -> &'static str {
        match self {
            Self::One => "alt_one",
            Self::Two => "alt_two",
        }
    }

    pub(crate) fn as_sql(self) -> i64 {
        match self {
            Self::One => 1,
            Self::Two => 2,
        }
    }

    pub(crate) fn from_sql(value: i64) -> Result<Self> {
        match value {
            1 => Ok(Self::One),
            2 => Ok(Self::Two),
            other => bail!("Invalid checkpoint slot: {other}"),
        }
    }
}

/// `Persist` keeps the VM running, crash-consistent; `Hibernate` stops it with flat, clean disks.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckpointKind {
    Persist,
    Hibernate,
}

impl CheckpointKind {
    pub(crate) fn as_sql(self) -> &'static str {
        match self {
            Self::Persist => "persist",
            Self::Hibernate => "hibernate",
        }
    }

    pub(crate) fn from_sql(value: &str) -> Result<Self> {
        match value {
            "persist" => Ok(Self::Persist),
            "hibernate" => Ok(Self::Hibernate),
            other => bail!("Invalid checkpoint kind: {other}"),
        }
    }
}

/// Each disk's chain of file names in `disks/`, base first; the last one is the top.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct DiskChains {
    pub(crate) os: Vec<String>,
    pub(crate) workspace: Vec<String>,
}

impl DiskChains {
    fn files(&self) -> impl Iterator<Item = &String> {
        self.os.iter().chain(&self.workspace)
    }
}

/// The part of a slot's manifest that identifies its checkpoint and the disk files it holds.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct CheckpointHeader {
    pub(crate) kind: CheckpointKind,
    pub(crate) generation: u64,
    pub(crate) disks: DiskChains,
}

/// One VM's storage: live runtime, per-VM image constants, disk chains and two checkpoint slots.
#[derive(Clone, Debug)]
pub struct VmDirectory {
    path: PathBuf,
}

impl VmDirectory {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn archive(&self) -> PathBuf {
        self.path.join("workspace.tar.gz")
    }

    pub fn runtime(&self) -> RuntimeFiles {
        RuntimeFiles {
            path: self.path.join("runtime"),
        }
    }

    pub(crate) fn image(&self) -> ImageFiles {
        ImageFiles {
            path: self.path.join("image"),
        }
    }

    pub(crate) fn disks(&self) -> DiskFiles {
        DiskFiles {
            path: self.path.join("disks"),
        }
    }

    pub fn slot(&self, slot: CheckpointSlot) -> SlotFiles {
        SlotFiles {
            path: self.path.join(slot.directory()),
            disks: self.disks(),
        }
    }

    /// Deletes every disk file that neither slot's manifest nor the `live` chains name.
    pub(crate) async fn remove_unreferenced_disks(&self, live: Option<&DiskChains>) -> Result<()> {
        let mut referenced: HashSet<String> = live
            .map(|live| live.files().cloned().collect())
            .unwrap_or_default();
        for slot in [CheckpointSlot::One, CheckpointSlot::Two] {
            let slot = self.slot(slot);
            if tokio::fs::try_exists(slot.manifest()).await? {
                referenced.extend(slot.header().await?.disks.files().cloned());
            }
        }

        let disks = self.disks();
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
}

/// The live VM's logs and host keys, never part of a checkpoint.
pub struct RuntimeFiles {
    path: PathBuf,
}

impl RuntimeFiles {
    pub fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn qemu_log(&self) -> PathBuf {
        self.path.join("qemu.log")
    }

    pub(crate) fn serial_log(&self) -> PathBuf {
        self.path.join("serial.log")
    }

    pub(crate) fn known_hosts(&self) -> PathBuf {
        self.path.join("known_hosts")
    }
}

/// Per-VM constants written once at spawn and shared by every checkpoint.
pub(crate) struct ImageFiles {
    path: PathBuf,
}

impl ImageFiles {
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn seed(&self) -> PathBuf {
        self.path.join(IMAGE_SEED)
    }

    pub(crate) fn identity(&self) -> PathBuf {
        self.path.join("identity")
    }
}

/// Chain positions of the OS and workspace disks, named `<disk>-<number>.<format>`.
#[derive(Clone, Debug)]
pub(crate) struct DiskFiles {
    path: PathBuf,
}

impl DiskFiles {
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn file(&self, name: &str) -> PathBuf {
        self.path.join(name)
    }

    /// An OS disk position, flat or overlay; both are qcow2.
    pub(crate) fn os(number: u64) -> String {
        format!("{OS_DISK}-{number}.qcow2")
    }

    pub(crate) fn flat_workspace(number: u64) -> String {
        format!("{WORKSPACE_DISK}-{number}.raw")
    }

    pub(crate) fn workspace_overlay(number: u64) -> String {
        format!("{WORKSPACE_DISK}-{number}.qcow2")
    }

    /// A number above every existing position's, so new files never collide with old ones.
    pub(crate) async fn next_number(&self) -> Result<u64> {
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

/// QEMU's format name for a disk file in `disks/`.
pub(crate) fn disk_format(name: &str) -> &'static str {
    if name.ends_with(".raw") {
        "raw"
    } else {
        "qcow2"
    }
}

/// One checkpoint slot's files; its disks are chain positions in `disks/`.
pub struct SlotFiles {
    path: PathBuf,
    disks: DiskFiles,
}

impl SlotFiles {
    pub fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn disks(&self) -> &DiskFiles {
        &self.disks
    }

    pub fn memory(&self) -> PathBuf {
        self.path.join("memory.bin")
    }

    pub(crate) fn memory_done(&self) -> PathBuf {
        self.path.join("memory.done")
    }

    pub fn manifest(&self) -> PathBuf {
        self.path.join("manifest.json")
    }

    pub(crate) async fn header(&self) -> Result<CheckpointHeader> {
        let manifest = self.manifest();
        let bytes = tokio::fs::read(&manifest)
            .await
            .with_context(|| format!("Read checkpoint manifest {}", manifest.display()))?;

        serde_json::from_slice(&bytes)
            .with_context(|| format!("Parse checkpoint manifest {}", manifest.display()))
    }

    /// Fails unless the slot holds the checkpoint the database points to, with all of its files.
    pub(crate) async fn verify(
        &self,
        kind: CheckpointKind,
        generation: u64,
    ) -> Result<CheckpointHeader> {
        let header = self.header().await?;
        ensure!(
            header.generation == generation,
            "Checkpoint {} holds generation {}, but the database expects generation {generation}",
            self.path.display(),
            header.generation
        );
        ensure!(
            header.kind == kind,
            "Checkpoint {} is a {:?} checkpoint, but the database expects {kind:?}",
            self.path.display(),
            header.kind
        );
        let files = header
            .disks
            .files()
            .map(|name| self.disks.file(name))
            .chain([self.memory()]);
        for file in files {
            ensure!(
                tokio::fs::try_exists(&file).await?,
                "Checkpoint {} is missing {}",
                self.path.display(),
                file.display()
            );
        }

        Ok(header)
    }
}

#[cfg(test)]
#[path = "../../tests/autogen/workspace_layout.rs"]
mod tests;
