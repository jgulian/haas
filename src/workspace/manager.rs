use anyhow::Result;
use async_trait::async_trait;

use crate::{
    database::WorkspaceRecord,
    tools::{ToolCall, ToolOutput},
};

/// Routes workspace operations locally or, eventually, to another server.
/// A future remote manager must discover available workers, balance new workspace
/// allocations across them, and route later operations to the assigned worker.
#[async_trait]
pub trait WorkspaceManager: Send + Sync {
    type Data: Send;

    async fn create_workspace(&self, data: Self::Data) -> Result<WorkspaceRecord>;

    async fn execute(&self, id: &str, tool: ToolCall) -> Result<ToolOutput>;

    /// Backends must supply their actual environment before enabling the prompt metadata hook.
    async fn metadata(&self, _id: &str) -> Result<WorkspaceMetadata> {
        anyhow::bail!("Workspace metadata is not implemented yet")
    }

    /// Stopping an already stopped workspace succeeds.
    async fn stop_workspace(&self, id: &str) -> Result<()>;
}

/// Model-visible workspace environment; date follows the current host UTC clock.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct WorkspaceMetadata {
    pub directory: String,
    pub worktree: String,
    pub is_git_repo: bool,
    pub platform: String,
    pub date: String,
}

#[async_trait]
impl<W: WorkspaceManager> WorkspaceManager for std::sync::Arc<W> {
    type Data = W::Data;

    async fn create_workspace(&self, data: Self::Data) -> Result<WorkspaceRecord> {
        (**self).create_workspace(data).await
    }

    async fn execute(&self, id: &str, tool: ToolCall) -> Result<ToolOutput> {
        (**self).execute(id, tool).await
    }

    async fn metadata(&self, id: &str) -> Result<WorkspaceMetadata> {
        (**self).metadata(id).await
    }

    async fn stop_workspace(&self, id: &str) -> Result<()> {
        (**self).stop_workspace(id).await
    }
}
