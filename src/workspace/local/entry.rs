use std::path::Path;

use anyhow::{Context, Result, anyhow};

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
    residency: Option<Residency<V>>,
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
            residency: Some(Residency::Resident(workspace)),
            database_workspace,
        }
    }

    pub(super) fn is_available(&self) -> bool {
        self.residency.is_some()
    }

    pub(super) async fn resume(&mut self, checkpoint: &Path, runtime: &Path) -> Result<()> {
        self.ensure_resident(checkpoint, runtime).await
    }

    pub(super) async fn hibernate(&mut self, checkpoint: &Path, runtime: &Path) -> Result<()> {
        match self
            .residency
            .as_ref()
            .context("Workspace residency transition is incomplete")?
        {
            Residency::Resident(_) => {}
            Residency::Hibernated { .. } => return Ok(()),
        }

        let previous = self
            .residency
            .take()
            .context("Workspace residency transition is incomplete")?;
        let Residency::Resident(workspace) = previous else {
            unreachable!("residency was checked while holding the entry lock")
        };
        match workspace.hibernate(checkpoint).await {
            Ok(image) => {
                self.residency = Some(Residency::Hibernated { image });
                tokio::fs::remove_dir_all(runtime)
                    .await
                    .context("Remove stopped VM runtime")?;
                self.database_workspace
                    .set_state(WorkspaceState::Swapped {
                        path: checkpoint.to_path_buf(),
                    })
                    .await
            }
            Err(error) => Err(error.context("Hibernate workspace")),
        }
    }

    pub(super) async fn execute(
        &mut self,
        request: WorkspaceRequest,
        checkpoint: &Path,
        runtime: &Path,
    ) -> Result<ToolOutput> {
        self.ensure_resident(checkpoint, runtime).await?;
        let workspace = match self.residency.as_ref() {
            Some(Residency::Resident(workspace)) => workspace,
            _ => return Err(anyhow!("Workspace is not resident")),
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
        match self.residency.as_ref() {
            Some(Residency::Resident(workspace)) => workspace.metadata().await,
            _ => Err(anyhow!("Workspace is not resident")),
        }
    }

    pub(super) async fn close(&mut self) -> Result<()> {
        match self.residency.take() {
            Some(Residency::Resident(workspace)) => workspace.teardown().await,
            Some(Residency::Hibernated { .. }) | None => Ok(()),
        }
    }

    async fn ensure_resident(&mut self, checkpoint: &Path, runtime: &Path) -> Result<()> {
        match self
            .residency
            .as_ref()
            .context("Workspace residency transition is incomplete")?
        {
            Residency::Resident(_) => return Ok(()),
            Residency::Hibernated { .. } => {}
        }

        let previous = self
            .residency
            .take()
            .context("Workspace residency transition is incomplete")?;
        let Residency::Hibernated { image } = previous else {
            unreachable!("residency was checked while holding the entry lock")
        };
        match Workspace::restore(checkpoint, runtime, image.clone()).await {
            Ok(workspace) => {
                self.residency = Some(Residency::Resident(workspace));
                tokio::fs::remove_dir_all(checkpoint)
                    .await
                    .context("Remove restored VM checkpoint")?;
                self.database_workspace
                    .set_state(WorkspaceState::Live)
                    .await
            }
            Err(error) => {
                self.residency = Some(Residency::Hibernated { image });
                Err(error.context("Restore workspace"))
            }
        }
    }
}

impl<V: Vm> WorkspaceResidencySource for WorkspaceEntry<V> {
    fn residency(&self) -> Option<WorkspaceResidency> {
        match self.residency.as_ref()? {
            Residency::Resident(_) => Some(WorkspaceResidency::Resident),
            Residency::Hibernated { .. } => Some(WorkspaceResidency::Hibernated),
        }
    }
}
