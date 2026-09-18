use std::{collections::BTreeMap, path::Path, sync::Arc};

use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use super::{Scenario, ScriptedVm};
use crate::workspace::vm::OfflineDisk;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SavedState {
    version: u32,
    scenario: Scenario,
    positions: Vec<usize>,
}

impl SavedState {
    async fn load(checkpoint: &Path) -> Result<Self> {
        let state: Self =
            serde_json::from_slice(&tokio::fs::read(checkpoint.join("scripted.json")).await?)?;
        ensure!(
            state.version == 1,
            "unsupported scripted checkpoint version"
        );
        state.scenario.validate()?;
        ensure!(
            state.positions.len() == state.scenario.sequences.len()
                && state
                    .positions
                    .iter()
                    .zip(&state.scenario.sequences)
                    .all(|(position, sequence)| *position <= sequence.steps.len()),
            "invalid scripted checkpoint positions"
        );

        Ok(state)
    }
}

impl ScriptedVm {
    pub(super) async fn save(&self, checkpoint: &Path) -> Result<()> {
        let state = SavedState {
            version: 1,
            scenario: (*self.scenario).clone(),
            positions: self.positions.lock().await.clone(),
        };
        let parent = checkpoint
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        let staging = tempfile::Builder::new()
            .prefix(".scripted-checkpoint-")
            .tempdir_in(parent)?;
        let file = staging.path().join("scripted.json");
        tokio::fs::write(&file, serde_json::to_vec(&state)?).await?;
        tokio::fs::File::open(&file).await?.sync_all().await?;
        tokio::fs::File::open(staging.path())
            .await?
            .sync_all()
            .await?;

        // Publish only complete state, and never replace an existing checkpoint.
        rustix::fs::renameat_with(
            rustix::fs::CWD,
            staging.path(),
            rustix::fs::CWD,
            checkpoint,
            rustix::fs::RenameFlags::NOREPLACE,
        )?;
        tokio::fs::File::open(parent).await?.sync_all().await?;

        Ok(())
    }

    pub(super) async fn load(checkpoint: &Path, work_dir: &Path) -> Result<Self> {
        let state = SavedState::load(checkpoint).await?;
        tokio::fs::create_dir(work_dir).await?;

        Ok(Self {
            scenario: Arc::new(state.scenario),
            positions: Mutex::new(state.positions),
        })
    }
}

/// Immutable fixture files, independent of the command sequence cursors.
pub struct ScriptedOfflineDisk {
    files: BTreeMap<String, Vec<u8>>,
}

impl ScriptedOfflineDisk {
    pub(super) async fn open(checkpoint: &Path) -> Result<Self> {
        Ok(Self {
            files: SavedState::load(checkpoint).await?.scenario.files,
        })
    }
}

#[async_trait]
impl OfflineDisk for ScriptedOfflineDisk {
    async fn read_file(&self, path: &Path) -> Result<Vec<u8>> {
        ensure!(path.is_absolute(), "guest file path must be absolute");
        self.files
            .get(path.to_str().context("guest path must be UTF-8")?)
            .cloned()
            .context("file missing from scripted disk fixture")
    }
}
