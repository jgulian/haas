use anyhow::{Context, Result, ensure};

use crate::tools::{ToolOutput, WorkspaceOperation};

use crate::workspace::{
    GUEST_WORKSPACE,
    layout::{CheckpointSlot, VmDirectory},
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
    pub async fn setup(
        config: V::Config,
        data: WorkspaceData,
        directory: &VmDirectory,
    ) -> Result<Self> {
        let (vm, image) = V::spawn(config, &data.archive, directory).await?;
        let initialized = async {
            vm.wait_until_ready().await?;
            // Git arrives in cloud-init's final stage, after the workspace disk is mounted.
            super::metadata::wait_for_git(&vm).await?;
            let mounted = vm
                .exec(&format!("grep -qs ' {GUEST_WORKSPACE} ' /proc/mounts"))
                .await?;
            ensure!(
                mounted.success(),
                "Workspace disk is not mounted at {GUEST_WORKSPACE}"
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

    /// Save a crash-consistent checkpoint into `slot` while this VM keeps running.
    pub async fn persist(&self, slot: CheckpointSlot, generation: u64) -> Result<()> {
        self.vm.persist(slot, generation).await
    }

    /// Save this VM into `slot` for `teardown`, returning metadata needed to restore it.
    pub async fn hibernate(&self, slot: CheckpointSlot, generation: u64) -> Result<ImageMetadata> {
        self.vm.hibernate(slot, generation).await?;
        Ok(self.image.clone())
    }

    /// Restore saved execution state without repeating workspace initialization.
    pub async fn restore(
        directory: &VmDirectory,
        slot: CheckpointSlot,
        image: ImageMetadata,
    ) -> Result<Self> {
        let vm = V::restore(directory, slot).await?;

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
