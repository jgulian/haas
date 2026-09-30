//! A VM's directory: the live runtime and two checkpoint slots, each owned by the backend.
use std::path::{Path, PathBuf};

use super::checkpoint::CheckpointSlot;

/// One VM's storage root. Backends add their own files beside `runtime/` and the slots.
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

    pub fn runtime(&self) -> RuntimeFiles {
        RuntimeFiles {
            path: self.path.join("runtime"),
        }
    }

    pub fn slot(&self, slot: CheckpointSlot) -> SlotFiles {
        SlotFiles {
            path: self.path.join(slot.directory()),
            directory: self.clone(),
        }
    }
}

/// The live VM's files, never part of a checkpoint.
#[derive(Clone, Debug)]
pub struct RuntimeFiles {
    path: PathBuf,
}

impl RuntimeFiles {
    pub fn path(&self) -> &Path {
        &self.path
    }
}

/// One checkpoint slot's files. A slot is valid exactly when its manifest exists.
#[derive(Clone, Debug)]
pub struct SlotFiles {
    path: PathBuf,
    directory: VmDirectory,
}

impl SlotFiles {
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// The VM directory holding this slot, where backends keep files slots share.
    pub(crate) fn directory(&self) -> &VmDirectory {
        &self.directory
    }

    pub fn memory(&self) -> PathBuf {
        self.path.join("memory.bin")
    }

    pub fn manifest(&self) -> PathBuf {
        self.path.join("manifest.json")
    }
}
