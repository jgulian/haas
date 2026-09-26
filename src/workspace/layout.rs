//! Where workspace files live, on the host and inside the guest.
//!
//! ```text
//! <image dir>/                      prepared by qemu-image, shared by every VM
//!   base.qcow2                      IMAGE_DISK: OS disk the runtime disk is flattened from
//!   seed.img                        IMAGE_SEED: cloud-init seed
//!   id_ed25519                      IMAGE_IDENTITY: SSH private key
//!   metadata.json                   IMAGE_METADATA: platform
//!
//! <state dir>/workspaces/<id>/      VmDirectory
//!   workspace.tar.gz                uploaded archive the workspace disk is built from
//!   image/                          ImageFiles: per-VM constants, written once at spawn
//!     seed.img
//!     identity                      copy of the image's SSH key
//!   runtime/                        RuntimeFiles: the live VM, never a checkpoint
//!     disk.qcow2                    OS disk
//!     workspace.raw                 sparse ext4 disk, labelled WORKSPACE_LABEL
//!     qemu.log
//!     serial.log
//!     known_hosts
//!   alt_one/                        SlotFiles: checkpoint slot; the database names the current one
//!     disk.qcow2
//!     workspace.raw
//!     memory.bin                    saved RAM and device state
//!     memory.done                   marker written when the RAM stream finishes
//!     manifest.json                 QEMU config, version and generation
//!   alt_two/                        SlotFiles: same shape as alt_one
//!
//! /tmp/haas-qmp-XXXXXX/             per QEMU process, removed with it
//!   qmp.sock
//!   qga.sock
//!
//! inside the guest:
//!   GUEST_WORKSPACE (/workspace)    workspace.raw, mounted by label
//! ```
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, ensure};
use serde::Deserialize;

pub(crate) const GUEST_WORKSPACE: &str = "/workspace";

pub(crate) const WORKSPACE_LABEL: &str = "workspace";

pub(crate) const IMAGE_DISK: &str = "base.qcow2";

pub(crate) const IMAGE_SEED: &str = "seed.img";

pub(crate) const IMAGE_IDENTITY: &str = "id_ed25519";

pub(crate) const IMAGE_METADATA: &str = "metadata.json";

const DISK: &str = "disk.qcow2";

const WORKSPACE_DISK: &str = "workspace.raw";

#[derive(Deserialize)]
struct ManifestHeader {
    generation: u64,
}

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
}

/// One VM's storage: its live runtime, per-VM image constants and two checkpoint slots.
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

    pub fn slot(&self, slot: CheckpointSlot) -> SlotFiles {
        SlotFiles {
            path: self.path.join(slot.directory()),
        }
    }
}

/// The live VM's files, never part of a checkpoint.
pub struct RuntimeFiles {
    path: PathBuf,
}

impl RuntimeFiles {
    pub fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn disk(&self) -> PathBuf {
        self.path.join(DISK)
    }

    pub(crate) fn workspace_disk(&self) -> PathBuf {
        self.path.join(WORKSPACE_DISK)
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

/// One checkpoint slot's files.
pub struct SlotFiles {
    path: PathBuf,
}

impl SlotFiles {
    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn disk(&self) -> PathBuf {
        self.path.join(DISK)
    }

    pub fn workspace_disk(&self) -> PathBuf {
        self.path.join(WORKSPACE_DISK)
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

    /// Fails unless the manifest records the generation the database points to.
    pub(crate) async fn verify_generation(&self, expected: u64) -> Result<()> {
        let manifest = self.manifest();
        let bytes = tokio::fs::read(&manifest)
            .await
            .with_context(|| format!("Read checkpoint manifest {}", manifest.display()))?;
        let header: ManifestHeader = serde_json::from_slice(&bytes)
            .with_context(|| format!("Parse checkpoint manifest {}", manifest.display()))?;
        ensure!(
            header.generation == expected,
            "Checkpoint {} holds generation {}, but the database expects generation {expected}",
            self.path.display(),
            header.generation
        );

        Ok(())
    }
}
