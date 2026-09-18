use anyhow::{Context, Result};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use crate::workspace::{
    LocalWorkspaceManager, WorkspaceConfig, WorkspaceData,
    manager::WorkspaceManager,
    qemu::{Accelerator, Qemu, SshConfig},
    scripted::{Scenario, ScriptedVm},
};

/// Local workspace settings, supplied by the outer application.
pub struct LocalConfig {
    pub image: PathBuf,
    pub accelerator: Accelerator,
    pub scenario: Option<PathBuf>,
}

impl LocalConfig {
    pub async fn create(
        self,
        root: &Path,
    ) -> Result<Arc<dyn WorkspaceManager<Data = WorkspaceData>>> {
        if let Some(path) = self.scenario {
            let scenario = Scenario::load(path)
                .await
                .context("Load scripted VM scenario")?;
            return Ok(Arc::new(LocalWorkspaceManager::<ScriptedVm>::new(
                root,
                WorkspaceConfig {
                    vm: scenario,
                    ready_timeout: Duration::from_secs(5),
                },
            )?));
        }

        let image = self.image;
        let config = WorkspaceConfig {
            vm: Qemu::builder()
                .disk(image.join("base.qcow2"))
                .seed(image.join("seed.img"))
                .ssh(SshConfig {
                    identity_file: Some(image.join("id_ed25519")),
                    ..Default::default()
                })
                .accelerator(self.accelerator),
            ..Default::default()
        };
        Ok(Arc::new(LocalWorkspaceManager::<Qemu>::new(root, config)?))
    }
}
