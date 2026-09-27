//! A VM's directory: the live runtime and two checkpoint slots, each owned by the backend.
use anyhow::{Context, Result, ensure};
use std::path::{Path, PathBuf};

use super::checkpoint::{CheckpointHeader, CheckpointKind, CheckpointSlot};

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

    pub(crate) async fn header(&self) -> Result<CheckpointHeader> {
        let manifest = self.manifest();
        let bytes = tokio::fs::read(&manifest)
            .await
            .with_context(|| format!("Read checkpoint manifest {}", manifest.display()))?;

        serde_json::from_slice(&bytes)
            .with_context(|| format!("Parse checkpoint manifest {}", manifest.display()))
    }

    /// Fails unless the slot holds the checkpoint the database points to, with its memory.
    ///
    /// # Errors
    /// - The manifest is missing or unparsable, its kind or generation differ, or the
    ///   memory file is missing.
    pub(crate) async fn verify(&self, kind: CheckpointKind, generation: u64) -> Result<()> {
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
        ensure!(
            tokio::fs::try_exists(self.memory()).await?,
            "Checkpoint {} is missing {}",
            self.path.display(),
            self.memory().display()
        );

        Ok(())
    }
}
