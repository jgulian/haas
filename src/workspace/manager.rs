use std::{path::PathBuf, sync::Arc};

use anyhow::Result;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::{
    database::WorkspaceRecord,
    tools::{ToolOutput, WorkspaceOperation},
};

#[derive(Clone, Debug)]
pub struct WorkspaceData {
    /// Host tar.gz path, extracted by the guest tar command as the SSH user.
    pub archive: PathBuf,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WorkspaceHint {
    TurnStarted,
    TurnFinished,
}

/// Execution input with a required invocation link. The original
/// operation remains intact; the authoritative worker computes its analysis.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WorkspaceRequest {
    #[serde(flatten)]
    pub operation: WorkspaceOperation,
    pub invocation_id: String,
}

/// Routes workspace operations locally or to a configured workspace server.
/// A future worker-pool manager must discover available workers, balance new workspace
/// allocations across them, and route later operations to the assigned worker.
#[async_trait]
pub trait WorkspaceManager: Send + Sync {
    type Data: Send;

    async fn create_workspace(&self, data: Self::Data) -> Result<WorkspaceRecord>;

    async fn hint(&self, id: &str, hint: WorkspaceHint) -> Result<()>;

    async fn execute(&self, id: &str, request: WorkspaceRequest) -> Result<ToolOutput>;

    /// Backends must supply their actual environment before enabling the prompt metadata hook.
    async fn metadata(&self, id: &str) -> Result<WorkspaceMetadata>;

    /// Remove the workspace from the working set, retaining its files. Repeated close succeeds.
    async fn close_workspace(&self, id: &str) -> Result<()>;
}

/// Model-visible workspace environment; date follows the current host UTC clock.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceMetadata {
    pub directory: String,
    pub worktree: String,
    pub is_git_repo: bool,
    pub platform: String,
    pub date: String,
}

#[async_trait]
impl<W: WorkspaceManager + ?Sized> WorkspaceManager for Arc<W> {
    type Data = W::Data;

    async fn create_workspace(&self, data: Self::Data) -> Result<WorkspaceRecord> {
        (**self).create_workspace(data).await
    }

    async fn hint(&self, id: &str, hint: WorkspaceHint) -> Result<()> {
        (**self).hint(id, hint).await
    }

    async fn execute(&self, id: &str, request: WorkspaceRequest) -> Result<ToolOutput> {
        (**self).execute(id, request).await
    }

    async fn metadata(&self, id: &str) -> Result<WorkspaceMetadata> {
        (**self).metadata(id).await
    }

    async fn close_workspace(&self, id: &str) -> Result<()> {
        (**self).close_workspace(id).await
    }
}
