mod add_instance;
mod add_session;
mod end_lease;
mod listen_for_free_leases;
mod renew_lease;
mod take_lease;

use std::num::{NonZeroU16, NonZeroU32};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use sqlx::Type;

use open_responses::{FunctionTool, ReasoningEffort};

pub use add_instance::add_instance;
pub use add_session::add_session;
pub use end_lease::end_lease;
pub use listen_for_free_leases::listen_for_free_leases;
pub use renew_lease::renew_lease;
pub use take_lease::take_lease;

const NOTIFY_FREE_LEASE: &str = "SELECT pg_notify('free_lease', '')";

pub const LEASE_DURATION: Duration = Duration::from_secs(3 * 60);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WorkspaceId(pub u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AgentId(pub u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LeaseTarget {
    Workspace(WorkspaceId),
    Agent(AgentId),
}

impl LeaseTarget {
    pub fn instance_id(self) -> i64 {
        match self {
            LeaseTarget::Workspace(WorkspaceId(instance))
            | LeaseTarget::Agent(AgentId(instance)) => instance as i64,
        }
    }
}

#[derive(Debug, PartialEq)]
pub enum EndReason {
    Frozen,
    Restored,
    CouldNotStart(String),
    Faulted(String),
    Lost,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Type)]
#[sqlx(type_name = "instance_kind", rename_all = "lowercase")]
pub enum InstanceKind {
    Workspace,
    Agent,
}

impl InstanceKind {
    pub(crate) fn lease_target(self, instance: i64) -> LeaseTarget {
        match self {
            InstanceKind::Workspace => LeaseTarget::Workspace(WorkspaceId(instance as u64)),
            InstanceKind::Agent => LeaseTarget::Agent(AgentId(instance as u64)),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum InstanceConfig {
    Workspace {
        memory_gbs: NonZeroU16,
        cpus: NonZeroU16,
        disk_gbs: NonZeroU32,
    },
    Agent,
}

impl InstanceConfig {
    fn kind(&self) -> InstanceKind {
        match self {
            InstanceConfig::Workspace { .. } => InstanceKind::Workspace,
            InstanceConfig::Agent => InstanceKind::Agent,
        }
    }
}

#[derive(Serialize, Deserialize)]
pub struct SessionMetadata {
    pub harness_model: String,
    pub reasoning_effort: Option<ReasoningEffort>,
    pub context_window: u64,
    pub tools: Vec<FunctionTool>,
    pub model_request_handler: ModelRequestHandler,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelRequestHandler {
    Remote { url: String, credentials: String },
}

pub struct TakenLease {
    pub session: i64,
    pub target: LeaseTarget,
    pub fence: i64,
}
