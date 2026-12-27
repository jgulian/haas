use std::net::Ipv4Addr;

use rmpv::Value;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::agent::Agent;
use super::save::AppServerSave;
use harness::History;

/// Configuration for [`super::AppServer`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AppServerConfig {
    pub model: String,
    pub reasoning_effort: Option<open_responses::ReasoningEffort>,
    pub context_window: u64,
    pub mcp_servers: Vec<String>,
    /// The gateway's address, where Codex is told its model and its MCP servers
    /// are: the model at `/v1`, and each server at [`AppServerConfig::mcp_path`].
    pub gateway: Ipv4Addr,
    /// The instance the agent's commands run in, whose exec server is told when
    /// the agent's turns start and end.
    pub workspace: usize,
    /// The address of `workspace`, whose exec server listens at
    /// [`crate::exec_server::PORT`].
    pub exec_server: Ipv4Addr,
}

impl AppServerConfig {
    /// The path on the gateway Codex calls its model at.
    pub const MODEL_PATH: &str = "/v1/responses";

    /// The path on the gateway Codex calls the MCP server `name` at.
    pub fn mcp_path(name: &str) -> String {
        format!("/mcp/{name}")
    }
}

/// The state of an app server that hasn't booted yet, so it has no thread.
impl From<AppServerConfig> for Value {
    fn from(config: AppServerConfig) -> Value {
        Value::from(AppServerSave {
            config,
            token: Uuid::new_v4().to_string(),
            agent: Agent::default(),
            history: History::default(),
        })
    }
}
