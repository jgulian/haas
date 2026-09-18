use std::{path::PathBuf, time::Duration};

use anyhow::{Context, Result, ensure};

use crate::tools::{ToolCall, ToolOutput};

use super::{
    qemu::{Qemu, QemuBuilder, image::ImageMetadata},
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

#[derive(Clone, Debug)]
pub struct WorkspaceData {
    /// Host tar.gz path, extracted by the guest tar command as the SSH user.
    pub archive: PathBuf,
}

/// One initialized VM. QEMU remains the default implementation.
pub struct Workspace<V: Vm = Qemu> {
    vm: V,
    image: ImageMetadata,
}

impl Workspace {
    /// Start QEMU and extract the archive into /workspace before returning.
    /// Requires host scp and guest tar, SFTP support, and passwordless doas.
    pub async fn setup(config: WorkspaceConfig, data: WorkspaceData) -> Result<Self> {
        let image = ImageMetadata::read(config.vm.disk_path()?).await?;
        let archive = tokio::fs::canonicalize(&data.archive)
            .await
            .context("Find workspace archive")?;
        let vm = config.vm.spawn().await?;

        Self::from_vm(vm, image, WorkspaceData { archive }, config.ready_timeout).await
    }
}

impl<V: Vm> Workspace<V> {
    /// Initialize through the same VM interface for real and scripted guests.
    pub async fn from_vm(
        vm: V,
        image: ImageMetadata,
        data: WorkspaceData,
        ready_timeout: Duration,
    ) -> Result<Self> {
        let archive = data.archive;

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

    pub async fn execute(&self, tool: ToolCall) -> Result<ToolOutput> {
        super::execution::execute(&self.vm, tool).await
    }

    pub async fn metadata(&self) -> Result<super::manager::WorkspaceMetadata> {
        super::metadata::read(&self.vm, &self.image).await
    }

    pub async fn teardown(self) -> Result<()> {
        self.vm.kill().await
    }
}
