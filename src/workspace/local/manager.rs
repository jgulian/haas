use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use anyhow::{Context, Result};
use async_trait::async_trait;
use tokio::sync::Mutex;

use crate::{
    database::{Database, WorkspaceRecord, WorkspaceState},
    tools::{ToolOutput, analyze},
};

use crate::workspace::{
    Workspace, WorkspaceConfig, WorkspaceData,
    manager::{WorkspaceManager, WorkspaceMetadata, WorkspaceRequest},
    qemu::Qemu,
    vm::Vm,
};

/// Owns storage and routes requests to live workspaces.
/// Closing removes an entry but retains its files. There is no restart recovery yet.
pub struct LocalWorkspaceManager<V: Vm = Qemu> {
    config: WorkspaceConfig<V::Config>,
    workspaces: Mutex<HashMap<String, Arc<WorkspaceEntry<V>>>>,
    work_dir: PathBuf,
    next_id: AtomicU64,
    database: Database,
}

struct WorkspaceEntry<V: Vm> {
    directory: PathBuf,
    workspace: Mutex<Option<Workspace<V>>>,
    database: crate::database::Workspace,
}

impl<V: Vm + 'static> LocalWorkspaceManager<V> {
    pub fn new(
        database: Database,
        work_dir: impl AsRef<Path>,
        config: WorkspaceConfig<V::Config>,
    ) -> Result<Self> {
        std::fs::create_dir_all(&work_dir)?;

        Ok(Self {
            config,
            workspaces: Mutex::new(HashMap::new()),
            work_dir: std::fs::canonicalize(work_dir)?,
            next_id: AtomicU64::new(1),
            database,
        })
    }

    pub async fn workspace_directory(&self, id: &str) -> Result<PathBuf> {
        Ok(self.entry(id).await?.directory.clone())
    }

    async fn entry(&self, id: &str) -> Result<Arc<WorkspaceEntry<V>>> {
        self.workspaces
            .lock()
            .await
            .get(id)
            .cloned()
            .context("Unknown workspace")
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
}

#[async_trait]
impl<V: Vm + 'static> WorkspaceManager for LocalWorkspaceManager<V> {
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
            &directory.join("vm"),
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
        let entry = Arc::new(WorkspaceEntry {
            directory,
            workspace: Mutex::new(Some(workspace)),
            database: database_workspace,
        });
        self.workspaces.lock().await.insert(id.clone(), entry);

        Ok(record)
    }

    async fn execute(&self, id: &str, request: WorkspaceRequest) -> Result<ToolOutput> {
        let entry = self.entry(id).await?;

        // The worker owns admitted work even when the requesting connection closes.
        tokio::spawn(async move {
            let workspace = entry.workspace.lock().await;
            let workspace = workspace.as_ref().context("Workspace is closed")?;
            let operation = request.operation;
            let analysis = analyze(&operation);
            let record = entry
                .database
                .append_tool_call(operation.clone(), analysis, request.invocation_id)
                .await?;
            let output = workspace.execute(operation).await?;
            entry.database.commit_tool_call(record.number).await?;

            Ok(output)
        })
        .await?
    }

    async fn metadata(&self, id: &str) -> Result<WorkspaceMetadata> {
        let entry = self.entry(id).await?;
        let workspace = entry.workspace.lock().await;

        workspace
            .as_ref()
            .context("Workspace is closed")?
            .metadata()
            .await
    }

    async fn close_workspace(&self, id: &str) -> Result<()> {
        let entry = self.workspaces.lock().await.remove(id);
        let Some(entry) = entry else { return Ok(()) };
        let mut workspace = entry.workspace.lock().await;
        if let Some(workspace) = workspace.take() {
            workspace.teardown().await?;
        }

        Ok(())
    }
}
