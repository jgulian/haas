use std::path::Path;

use anyhow::{Context, Result, ensure};

use crate::tools::{ToolOutput, WorkspaceOperation};

use crate::workspace::{
    manager::{WorkspaceData, WorkspaceMetadata},
    qemu::{ImageMetadata, Qemu},
    vm::Vm,
};

/// One initialized VM. QEMU remains the default implementation.
pub struct Workspace<V: Vm = Qemu> {
    vm: V,
    image: ImageMetadata,
}

impl<V: Vm> Workspace<V> {
    /// Start a VM in manager-owned storage and initialize the guest workspace.
    pub async fn setup(config: V::Config, data: WorkspaceData, work_dir: &Path) -> Result<Self> {
        let archive = tokio::fs::canonicalize(&data.archive)
            .await
            .context("Find workspace archive")?;
        let (vm, image) = V::spawn(config, work_dir).await?;
        let initialized = async {
            vm.wait_until_ready().await?;
            super::metadata::wait_for_git(&vm).await?;

            let output = vm
                .exec(
                    "doas -n mkdir -p /workspace /workspace-input && doas -n chown \"$(id -u):$(id -g)\" /workspace /workspace-input",
                )
                .await?;
            ensure!(
                output.success(),
                "Create workspace directory: {}",
                output.stderr
            );

            vm.scp_to(&archive, "/workspace-input/workspace.tar.gz").await?;
            let output = vm.exec("tar -xzf /workspace-input/workspace.tar.gz -C /workspace").await?;
            ensure!(
                output.success(),
                "Extract workspace archive: {}",
                output.stderr
            );

            Ok::<_, anyhow::Error>(())
        }
        .await;

        if let Err(error) = initialized {
            vm.kill()
                .await
                .context(format!("Workspace setup failed: {error:#}; cleanup failed"))?;
            return Err(error);
        }

        Ok(Self { vm, image })
    }

    /// Save this VM for `teardown`, returning metadata needed to restore the workspace.
    /// After failure or cancellation the workspace remains usable.
    pub async fn hibernate(&self, path: &Path) -> Result<ImageMetadata> {
        self.vm.hibernate(path).await?;
        Ok(self.image.clone())
    }

    /// Restore saved execution state without repeating workspace initialization.
    pub async fn restore(checkpoint: &Path, work_dir: &Path, image: ImageMetadata) -> Result<Self> {
        let vm = V::restore(checkpoint, work_dir).await?;

        if let Err(error) = vm.wait_until_ready().await {
            vm.kill()
                .await
                .context("Clean up VM after failed restore readiness")?;
            return Err(error);
        }

        Ok(Self { vm, image })
    }

    pub async fn execute(&self, operation: WorkspaceOperation) -> Result<ToolOutput> {
        super::execution::execute(&self.vm, operation).await
    }

    pub async fn metadata(&self) -> Result<WorkspaceMetadata> {
        super::metadata::read(&self.vm, &self.image).await
    }

    pub async fn teardown(self) -> Result<()> {
        self.vm.kill().await
    }
}
