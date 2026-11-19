use std::{
    collections::HashMap,
    num::{NonZeroU16, NonZeroU32},
};

use serde::{Deserialize, Serialize};

use crate::leases::InstanceKind;
use harness_standard::McpServer;
use open_responses::ReasoningEffort;

/// Everything a new session runs with: its agent's harness and its workspace.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SessionConfig {
    pub harness: HarnessConfig,
    pub workspace: WorkspaceConfig,
}

/// How a session's agent runs: the model its harness asks for, and where those model calls go.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct HarnessConfig {
    pub model: String,
    pub reasoning_effort: Option<ReasoningEffort>,
    pub context_window: u64,
    pub mcp_servers: HashMap<String, McpServer>,
    pub model_request_handler: ModelRequestHandler,
}

/// Where the agent's model calls go, and the credentials they're sent with.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelRequestHandler {
    Remote { url: String, credentials: String },
}

/// The room a session's workspace VM gets.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceConfig {
    pub memory_gbs: NonZeroU16,
    pub cpus: NonZeroU16,
    pub disk_gbs: NonZeroU32,
    /// The file store key of the tar.gz unpacked into the workspace. Only the API sets it, from the
    /// archive a session is created with.
    pub workspace_path: Option<String>,
}

/// The config an instance runs with, stored on its row. [`take_lease`](crate::leases::take_lease)
/// fits a workspace on a worker by the `memory_gbs` and `cpus` stored here.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum InstanceConfig {
    Workspace(WorkspaceConfig),
    Agent(HarnessConfig),
}

impl InstanceConfig {
    pub(crate) fn kind(&self) -> InstanceKind {
        match self {
            InstanceConfig::Workspace(_) => InstanceKind::Workspace,
            InstanceConfig::Agent(_) => InstanceKind::Agent,
        }
    }
}
