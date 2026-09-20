use std::{path::Path, time::Duration};

use anyhow::{Context, Result, ensure};

use crate::tools::{ToolOutput, WorkspaceOperation};

use crate::workspace::{
    manager::{WorkspaceData, WorkspaceMetadata},
    qemu::{ImageMetadata, Qemu, QemuBuilder},
    vm::Vm,
};

/// Host-side startup settings shared by a local manager's workspaces.
#[derive(Clone, Debug)]
pub struct WorkspaceConfig<C = QemuBuilder> {
    pub vm: C,
    pub ready_timeout: Duration,
}

impl<C: Default> Default for WorkspaceConfig<C> {
    fn default() -> Self {
        Self {
            vm: C::default(),
            ready_timeout: Duration::from_secs(240),
        }
    }
}

/// One initialized VM. QEMU remains the default implementation.
pub struct Workspace<V: Vm = Qemu> {
    vm: V,
    image: ImageMetadata,
}

impl<V: Vm> Workspace<V> {
    /// Start a VM in manager-owned storage and initialize the guest workspace.
    pub async fn setup(
        config: WorkspaceConfig<V::Config>,
        data: WorkspaceData,
        work_dir: &Path,
    ) -> Result<Self> {
        let archive = tokio::fs::canonicalize(&data.archive)
            .await
            .context("Find workspace archive")?;
        let (vm, image) = V::spawn(config.vm, work_dir).await?;
        let ready_timeout = config.ready_timeout;

        let initialized = async {
            vm.wait_until_ready(ready_timeout).await?;
            super::metadata::wait_for_git(&vm, ready_timeout).await?;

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

    /// Save and terminate this VM, returning metadata needed to restore the workspace.
    pub async fn hibernate(self, path: &Path) -> Result<ImageMetadata> {
        self.vm.hibernate(path).await?;

        Ok(self.image)
    }

    /// Restore saved execution state without repeating workspace initialization.
    pub async fn restore(
        checkpoint: &Path,
        work_dir: &Path,
        image: ImageMetadata,
        ready_timeout: Duration,
    ) -> Result<Self> {
        let vm = V::restore(checkpoint, work_dir).await?;

        if let Err(error) = vm.wait_until_ready(ready_timeout).await {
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

#[cfg(test)]
#[path = "../../../tests/autogen/workspace_hibernation.rs"]
mod hibernation_tests;
