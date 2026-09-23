use std::{io::ErrorKind, path::Path};

use anyhow::{Context, Result, bail};

use crate::{
    database::WorkspaceState,
    tools::{ToolOutput, analyze},
    workspace::{
        Workspace, WorkspaceResidency, WorkspaceResidencySource,
        manager::{WorkspaceMetadata, WorkspaceRequest},
        qemu::ImageMetadata,
        vm::Vm,
    },
};

pub(super) struct WorkspaceEntry<V: Vm> {
    residency: Residency<V>,
    database_workspace: crate::database::Workspace,
}

enum Residency<V: Vm> {
    Resident(Workspace<V>),
    Hibernated { image: ImageMetadata },
}

impl<V: Vm> WorkspaceEntry<V> {
    pub(super) fn new(
        database_workspace: crate::database::Workspace,
        workspace: Workspace<V>,
    ) -> Self {
        Self {
            residency: Residency::Resident(workspace),
            database_workspace,
        }
    }

    pub(super) async fn resume(&mut self, checkpoint: &Path, runtime: &Path) -> Result<()> {
        self.ensure_resident(checkpoint, runtime).await
    }

    /// The residency changes only after the checkpoint is published, so failure or
    /// cancellation leaves the workspace resident. A resident workspace owns no checkpoint.
    pub(super) async fn hibernate(&mut self, checkpoint: &Path, runtime: &Path) -> Result<()> {
        let Residency::Resident(workspace) = &self.residency else {
            return Ok(());
        };
        remove_stale(checkpoint)
            .await
            .context("Remove stale VM checkpoint")?;
        let image = workspace
            .hibernate(checkpoint)
            .await
            .context("Hibernate workspace")?;
        if let Residency::Resident(workspace) =
            std::mem::replace(&mut self.residency, Residency::Hibernated { image })
        {
            workspace.teardown().await.context("Stop hibernated VM")?;
        }
        tokio::fs::remove_dir_all(runtime)
            .await
            .context("Remove stopped VM runtime")?;
        self.database_workspace
            .set_state(WorkspaceState::Swapped {
                path: checkpoint.to_path_buf(),
            })
            .await
    }

    pub(super) async fn execute(
        &mut self,
        request: WorkspaceRequest,
        checkpoint: &Path,
        runtime: &Path,
    ) -> Result<ToolOutput> {
        self.ensure_resident(checkpoint, runtime).await?;
        let Residency::Resident(workspace) = &self.residency else {
            bail!("Workspace is not resident");
        };
        let operation = request.operation;
        let analysis = analyze(&operation);
        let record = self
            .database_workspace
            .append_tool_call(operation.clone(), analysis, request.invocation_id)
            .await?;
        let output = workspace.execute(operation).await?;
        self.database_workspace
            .commit_tool_call(record.number)
            .await?;
        Ok(output)
    }

    pub(super) async fn metadata(
        &mut self,
        checkpoint: &Path,
        runtime: &Path,
    ) -> Result<WorkspaceMetadata> {
        self.ensure_resident(checkpoint, runtime).await?;
        let Residency::Resident(workspace) = &self.residency else {
            bail!("Workspace is not resident");
        };
        workspace.metadata().await
    }

    pub(super) async fn close(self) -> Result<()> {
        match self.residency {
            Residency::Resident(workspace) => workspace.teardown().await,
            Residency::Hibernated { .. } => Ok(()),
        }
    }

    /// The checkpoint stays in place until the restored VM is resident, so failure or
    /// cancellation leaves the workspace hibernated. A hibernated workspace owns no runtime.
    async fn ensure_resident(&mut self, checkpoint: &Path, runtime: &Path) -> Result<()> {
        let Residency::Hibernated { image } = &self.residency else {
            return Ok(());
        };
        remove_stale(runtime)
            .await
            .context("Remove stale VM runtime")?;
        let workspace = Workspace::restore(checkpoint, runtime, image.clone())
            .await
            .context("Restore workspace")?;
        self.residency = Residency::Resident(workspace);
        tokio::fs::remove_dir_all(checkpoint)
            .await
            .context("Remove restored VM checkpoint")?;
        self.database_workspace
            .set_state(WorkspaceState::Live)
            .await
    }
}

impl<V: Vm> WorkspaceResidencySource for WorkspaceEntry<V> {
    fn residency(&self) -> WorkspaceResidency {
        match self.residency {
            Residency::Resident(_) => WorkspaceResidency::Resident,
            Residency::Hibernated { .. } => WorkspaceResidency::Hibernated,
        }
    }
}

async fn remove_stale(path: &Path) -> Result<()> {
    match tokio::fs::remove_dir_all(path).await {
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        result => Ok(result?),
    }
}
