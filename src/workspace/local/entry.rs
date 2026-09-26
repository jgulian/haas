use std::{collections::VecDeque, io::ErrorKind, path::Path};

use anyhow::{Context, Result, bail};

use crate::{
    database::{WorkspaceCheckpoint, WorkspaceState},
    tools::{ToolOutput, WorkspaceOperation, analyze},
    workspace::{
        Workspace, WorkspaceResidency, WorkspaceResidencySource,
        layout::{CheckpointSlot, VmDirectory},
        manager::{WorkspaceMetadata, WorkspaceRequest},
        qemu::ImageMetadata,
        vm::Vm,
    },
};

use super::offline::{self, OfflineCheckpoint, PendingWrite};

pub(super) struct WorkspaceEntry<V: Vm> {
    residency: Residency<V>,
    pending: VecDeque<PendingWrite>,
    directory: VmDirectory,
    database_workspace: crate::database::Workspace,
}

enum Residency<V: Vm> {
    Resident(Workspace<V>),
    Hibernated {
        image: ImageMetadata,
        checkpoint: WorkspaceCheckpoint,
        offline: OfflineCheckpoint<V>,
    },
}

impl<V: Vm> WorkspaceEntry<V> {
    pub(super) fn new(
        directory: VmDirectory,
        database_workspace: crate::database::Workspace,
        workspace: Workspace<V>,
    ) -> Self {
        Self {
            residency: Residency::Resident(workspace),
            pending: VecDeque::new(),
            directory,
            database_workspace,
        }
    }

    pub(super) async fn resume(&mut self) -> Result<()> {
        self.ensure_resident().await?;

        Ok(())
    }

    /// Writes the inactive slot and commits it in the database before leaving residency.
    pub(super) async fn hibernate(&mut self) -> Result<()> {
        let Residency::Resident(workspace) = &self.residency else {
            return Ok(());
        };
        let current = self.database_workspace.checkpoint().await?;
        let slot = current.map_or(CheckpointSlot::One, |current| current.slot.other());
        let generation = current.map_or(1, |current| current.generation + 1);
        remove_stale(self.directory.slot(slot).path())
            .await
            .context("Clear inactive checkpoint slot")?;
        let image = workspace
            .hibernate(slot, generation)
            .await
            .context("Hibernate workspace")?;
        let checkpoint = self
            .database_workspace
            .hibernate(
                slot,
                generation,
                self.pending.front().map(|pending| pending.record),
            )
            .await
            .context("Commit hibernation checkpoint")?;
        let hibernated = Residency::Hibernated {
            image,
            checkpoint,
            offline: OfflineCheckpoint::new(self.directory.slot(slot), generation),
        };
        if let Residency::Resident(workspace) = std::mem::replace(&mut self.residency, hibernated) {
            workspace.teardown().await.context("Stop hibernated VM")?;
        }
        tokio::fs::remove_dir_all(self.directory.runtime().path())
            .await
            .context("Remove stopped VM runtime")
    }

    pub(super) async fn execute(&mut self, request: WorkspaceRequest) -> Result<ToolOutput> {
        let operation = request.operation;
        let analysis = analyze(&operation);
        let record = self
            .database_workspace
            .append_tool_call(operation.clone(), analysis, request.invocation_id)
            .await?;

        if let Residency::Hibernated { offline, .. } = &mut self.residency {
            match &operation {
                WorkspaceOperation::ReadFile(read) if offline::in_workspace(&read.path) => {
                    return offline
                        .read(read, &self.pending)
                        .await
                        .context("File operation failed offline");
                }
                WorkspaceOperation::WriteFile(write) if offline::in_workspace(&write.path) => {
                    return offline
                        .write(write.clone(), record.number, &mut self.pending)
                        .await
                        .context("File operation failed offline");
                }
                _ => {}
            }
        }

        self.ensure_resident().await?.execute(operation).await
    }

    pub(super) async fn metadata(&mut self) -> Result<WorkspaceMetadata> {
        self.ensure_resident().await?.metadata().await
    }

    pub(super) async fn close(self) -> Result<()> {
        match self.residency {
            Residency::Resident(workspace) => workspace.teardown().await,
            Residency::Hibernated { .. } => Ok(()),
        }
    }

    /// Restores by copying the committed slot, so failure leaves it hibernated, then replays writes.
    async fn ensure_resident(&mut self) -> Result<&Workspace<V>> {
        if let Residency::Hibernated {
            image, checkpoint, ..
        } = &self.residency
        {
            self.restore(image.clone(), *checkpoint).await?;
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
            self.pending.pop_front();
        }

        Ok(workspace)
    }

    async fn restore(
        &mut self,
        image: ImageMetadata,
        checkpoint: WorkspaceCheckpoint,
    ) -> Result<()> {
        self.directory
            .slot(checkpoint.slot)
            .verify_generation(checkpoint.generation)
            .await?;
        remove_stale(self.directory.runtime().path())
            .await
            .context("Remove stale VM runtime")?;
        let workspace = Workspace::restore(&self.directory, checkpoint.slot, image)
            .await
            .context("Restore workspace")?;
        self.residency = Residency::Resident(workspace);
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
