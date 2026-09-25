use std::{collections::VecDeque, io::ErrorKind, path::Path};

use anyhow::{Context, Result, bail};

use crate::{
    database::WorkspaceState,
    tools::{ToolOutput, WorkspaceOperation, analyze},
    workspace::{
        Workspace, WorkspaceResidency, WorkspaceResidencySource,
        manager::{WorkspaceMetadata, WorkspaceRequest},
        qemu::ImageMetadata,
        vm::Vm,
    },
};

use super::offline::{self, OfflineCheckpoint, PendingWrite};

pub(super) struct WorkspaceEntry<V: Vm> {
    residency: Residency<V>,
    pending: VecDeque<PendingWrite>,
    database_workspace: crate::database::Workspace,
}

enum Residency<V: Vm> {
    Resident(Workspace<V>),
    Hibernated {
        image: ImageMetadata,
        offline: OfflineCheckpoint<V>,
    },
}

impl<V: Vm> WorkspaceEntry<V> {
    pub(super) fn new(
        database_workspace: crate::database::Workspace,
        workspace: Workspace<V>,
    ) -> Self {
        Self {
            residency: Residency::Resident(workspace),
            pending: VecDeque::new(),
            database_workspace,
        }
    }

    pub(super) async fn resume(&mut self, checkpoint: &Path, runtime: &Path) -> Result<()> {
        self.ensure_resident(checkpoint, runtime).await?;

        Ok(())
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
        let hibernated = Residency::Hibernated {
            image,
            offline: OfflineCheckpoint::new(),
        };
        if let Residency::Resident(workspace) = std::mem::replace(&mut self.residency, hibernated) {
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
        let operation = request.operation;
        let analysis = analyze(&operation);
        let record = self
            .database_workspace
            .append_tool_call(operation.clone(), analysis, request.invocation_id)
            .await?;

        if let Residency::Hibernated { offline, .. } = &mut self.residency {
            match &operation {
                WorkspaceOperation::ReadFile(read) if offline::in_workspace(&read.path) => {
                    let output = offline
                        .read(checkpoint, read, &self.pending)
                        .await
                        .context("File operation failed offline")?;
                    self.database_workspace
                        .commit_tool_call(record.number)
                        .await?;
                    return Ok(output);
                }
                WorkspaceOperation::WriteFile(write) if offline::in_workspace(&write.path) => {
                    return offline
                        .write(checkpoint, write.clone(), record.number, &mut self.pending)
                        .await
                        .context("File operation failed offline");
                }
                _ => {}
            }
        }

        let output = self
            .ensure_resident(checkpoint, runtime)
            .await?
            .execute(operation)
            .await?;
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
        self.ensure_resident(checkpoint, runtime)
            .await?
            .metadata()
            .await
    }

    pub(super) async fn close(self) -> Result<()> {
        match self.residency {
            Residency::Resident(workspace) => workspace.teardown().await,
            Residency::Hibernated { .. } => Ok(()),
        }
    }

    /// The checkpoint stays in place until the restored VM is resident, so failure or
    /// cancellation leaves the workspace hibernated. A hibernated workspace owns no runtime.
    /// Buffered offline writes replay before this returns.
    async fn ensure_resident(
        &mut self,
        checkpoint: &Path,
        runtime: &Path,
    ) -> Result<&Workspace<V>> {
        if let Residency::Hibernated { image, .. } = &self.residency {
            self.restore(checkpoint, runtime, image.clone()).await?;
        }
        let Residency::Resident(workspace) = &self.residency else {
            bail!("Workspace is not resident");
        };
        while let Some(pending) = self.pending.front() {
            let path = pending.write.path.display().to_string();
            workspace
                .execute(WorkspaceOperation::WriteFile(pending.write.clone()))
                .await
                .with_context(|| {
                    format!(
                        "Replay offline write to {path}; {} writes remain buffered",
                        self.pending.len()
                    )
                })?;
            let record = pending.record;
            self.pending.pop_front();
            self.database_workspace.commit_tool_call(record).await?;
        }

        Ok(workspace)
    }

    async fn restore(
        &mut self,
        checkpoint: &Path,
        runtime: &Path,
        image: ImageMetadata,
    ) -> Result<()> {
        remove_stale(runtime)
            .await
            .context("Remove stale VM runtime")?;
        let workspace = Workspace::restore(checkpoint, runtime, image)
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
