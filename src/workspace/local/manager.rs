use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};

use anyhow::{Context, Result};
use async_trait::async_trait;
use tokio::sync::Mutex;

use crate::{
    database::{Database, WorkspaceRecord, WorkspaceState},
    tools::ToolOutput,
};

use crate::workspace::{
    RefCountedTurnPolicy, ResidencyAction, Workspace, WorkspaceConfig, WorkspaceData,
    WorkspaceHint, WorkspaceResidencyPolicy,
    manager::{WorkspaceManager, WorkspaceMetadata, WorkspaceRequest},
    qemu::Qemu,
    vm::Vm,
};

use super::entry::WorkspaceEntry;

/// Owns storage and routes requests to resident or hibernated workspaces.
/// Closing removes an entry but retains its files. There is no restart recovery yet.
pub struct LocalWorkspaceManager<V: Vm = Qemu, P: WorkspaceResidencyPolicy = RefCountedTurnPolicy> {
    config: WorkspaceConfig<V::Config>,
    policy: Mutex<P>,
    workspaces: Mutex<HashMap<String, WorkspaceEntry<V>>>,
    work_dir: PathBuf,
    next_id: AtomicU64,
    database: Database,
}

impl<V, P> LocalWorkspaceManager<V, P>
where
    V: Vm + 'static,
    P: WorkspaceResidencyPolicy,
{
    pub fn new(
        database: Database,
        work_dir: impl AsRef<Path>,
        config: WorkspaceConfig<V::Config>,
    ) -> Result<Self>
    where
        P: Default,
    {
        std::fs::create_dir_all(&work_dir)?;

        Ok(Self {
            config,
            policy: Mutex::new(P::default()),
            workspaces: Mutex::new(HashMap::new()),
            work_dir: std::fs::canonicalize(work_dir)?,
            next_id: AtomicU64::new(1),
            database,
        })
    }

    fn allocate_directory(&self) -> Result<(String, PathBuf)> {
        loop {
            let id = self.next_id.fetch_add(1, Ordering::Relaxed).to_string();
            let path = self.work_dir.join(&id);

            match std::fs::create_dir(&path) {
                Ok(()) => return Ok((id, path)),
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(error.into()),
            }
        }
    }

    fn workspace_paths(&self, id: &str) -> (PathBuf, PathBuf) {
        let directory = self.work_dir.join(id);
        (directory.join("checkpoint"), directory.join("runtime"))
    }
}

#[async_trait]
impl<V, P> WorkspaceManager for LocalWorkspaceManager<V, P>
where
    V: Vm + 'static,
    P: WorkspaceResidencyPolicy,
{
    type Data = WorkspaceData;

    async fn create_workspace(&self, data: WorkspaceData) -> Result<WorkspaceRecord> {
        let (id, directory) = self.allocate_directory()?;
        let archive = directory.join("workspace.tar.gz");
        tokio::fs::copy(&data.archive, &archive)
            .await
            .context("Copy workspace archive")?;
        let workspace = Workspace::setup(
            self.config.clone(),
            WorkspaceData { archive },
            &directory.join("runtime"),
        )
        .await?;
        let record = WorkspaceRecord {
            id: id.clone(),
            state: WorkspaceState::Live,
        };
        let database_workspace = match self.database.create_workspace(record.clone()).await {
            Ok(workspace) => workspace,
            Err(error) => {
                if let Err(cleanup_error) = workspace.teardown().await {
                    return Err(error.context(format!(
                        "Publish initialized workspace to database failed; cleanup also failed: {cleanup_error:#}"
                    )));
                }

                return Err(error);
            }
        };
        self.workspaces.lock().await.insert(
            id.clone(),
            WorkspaceEntry::new(database_workspace, workspace),
        );

        Ok(record)
    }

    async fn hint(&self, id: &str, hint: WorkspaceHint) -> Result<()> {
        let mut policy = self.policy.lock().await;
        let mut workspaces = self.workspaces.lock().await;
        workspaces.get(id).context("Unknown workspace")?;
        let actions = policy.on_hint(id, hint, &workspaces)?;
        for action in actions {
            let target_id = match &action {
                ResidencyAction::Resume { workspace_id }
                | ResidencyAction::Hibernate { workspace_id } => workspace_id,
            };
            let (checkpoint, runtime) = self.workspace_paths(target_id);
            let entry = workspaces.get_mut(target_id).context("Unknown workspace")?;
            let result = match action {
                ResidencyAction::Resume { .. } => entry.resume(&checkpoint, &runtime).await,
                ResidencyAction::Hibernate { .. } => entry.hibernate(&checkpoint, &runtime).await,
            };
            if let Err(error) = result {
                if !entry.is_available() {
                    workspaces.remove(target_id);
                    policy.forget(target_id);
                }
                return Err(error);
            }
        }
        Ok(())
    }

    async fn execute(&self, id: &str, request: WorkspaceRequest) -> Result<ToolOutput> {
        let (checkpoint, runtime) = self.workspace_paths(id);
        let mut workspaces = self.workspaces.lock().await;
        workspaces
            .get_mut(id)
            .context("Unknown workspace")?
            .execute(request, &checkpoint, &runtime)
            .await
    }

    async fn metadata(&self, id: &str) -> Result<WorkspaceMetadata> {
        let (checkpoint, runtime) = self.workspace_paths(id);
        let mut workspaces = self.workspaces.lock().await;
        workspaces
            .get_mut(id)
            .context("Unknown workspace")?
            .metadata(&checkpoint, &runtime)
            .await
    }

    async fn close_workspace(&self, id: &str) -> Result<()> {
        let mut policy = self.policy.lock().await;
        let entry = self.workspaces.lock().await.remove(id);
        let Some(mut entry) = entry else {
            return Ok(());
        };
        policy.forget(id);
        entry.close().await
    }
}
