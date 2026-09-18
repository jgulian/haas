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
    database::{WorkspaceRecord, WorkspaceState},
    tools::{ToolCall, ToolOutput},
};

use super::{
    Workspace, WorkspaceConfig, WorkspaceData,
    manager::{WorkspaceManager, WorkspaceMetadata},
    qemu::Qemu,
    vm::Vm,
};

/// Process-local routing. Each workspace has its own execution/teardown lock.
/// Dropping the manager releases its VMs. Workspace directories are retained
/// under the supplied root after exit, including on setup failure.
pub struct LocalWorkspaceManager<V: Vm = Qemu> {
    config: WorkspaceConfig<V::Config>,
    workspaces: Mutex<HashMap<String, Arc<Mutex<Option<Workspace<V>>>>>>,
    work_dir: PathBuf,
    next_id: AtomicU64,
}

impl<V: Vm> LocalWorkspaceManager<V> {
    pub fn new(work_dir: impl AsRef<Path>, config: WorkspaceConfig<V::Config>) -> Result<Self> {
        std::fs::create_dir_all(&work_dir)?;

        Ok(Self {
            config,
            workspaces: Mutex::new(HashMap::new()),
            work_dir: std::fs::canonicalize(work_dir)?,
            next_id: AtomicU64::new(1),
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
}

#[async_trait]
impl<V: Vm> WorkspaceManager for LocalWorkspaceManager<V> {
    type Data = WorkspaceData;

    async fn create_workspace(&self, data: WorkspaceData) -> Result<WorkspaceRecord> {
        let (id, directory) = self.allocate_directory()?;

        let archive = directory.join("workspace.tar.gz");
        tokio::fs::copy(&data.archive, &archive)
            .await
            .context("Copy workspace archive")?;
        let (vm, image) = V::spawn(self.config.vm.clone(), &directory.join("vm")).await?;
        let workspace = Workspace::from_vm(
            vm,
            image,
            WorkspaceData { archive },
            self.config.ready_timeout,
        )
        .await?;

        self.workspaces
            .lock()
            .await
            .insert(id.clone(), Arc::new(Mutex::new(Some(workspace))));

        Ok(WorkspaceRecord {
            id,
            state: WorkspaceState::Live,
        })
    }

    async fn execute(&self, id: &str, tool: ToolCall) -> Result<ToolOutput> {
        let workspace = self
            .workspaces
            .lock()
            .await
            .get(id)
            .cloned()
            .context("Unknown workspace")?;
        let guard = workspace.lock().await;

        guard
            .as_ref()
            .context("Workspace has stopped")?
            .execute(tool)
            .await
    }

    async fn metadata(&self, id: &str) -> Result<WorkspaceMetadata> {
        let workspace = self
            .workspaces
            .lock()
            .await
            .get(id)
            .cloned()
            .context("Unknown workspace")?;
        let guard = workspace.lock().await;

        guard
            .as_ref()
            .context("Workspace has stopped")?
            .metadata()
            .await
    }

    async fn stop_workspace(&self, id: &str) -> Result<()> {
        let workspace = self.workspaces.lock().await.get(id).cloned();
        let Some(workspace) = workspace else {
            return Ok(());
        };

        let mut guard = workspace.lock().await;

        if let Some(workspace) = guard.take() {
            workspace.teardown().await?;
        }

        self.workspaces.lock().await.remove(id);

        Ok(())
    }
}
