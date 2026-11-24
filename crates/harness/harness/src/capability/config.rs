use std::collections::{BTreeMap, HashMap};

use rmpv::Value;
use serde::{Deserialize, Serialize};

use super::save::HarnessSave;
use super::turn_state::TurnState;
use machine::CapabilityAddress;

pub const ROOT_AGENT_THREAD: u64 = 0;

/// The directory in the workspace VM that an agent works in. It's empty, or
/// holds the session's workspace archive.
pub const WORKSPACE: &str = "/workspace";

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct HarnessConfiguration {
    pub mcp_servers: HashMap<String, McpServer>,
    pub model_request_handler: ModelRequestHandler,
    /// The capabilities, on any instance of the session, that are told each
    /// [`super::TurnEvent`].
    pub turn_listeners: Vec<CapabilityAddress>,
}

/// Where the agent's model calls go, and the credentials they're sent with.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelRequestHandler {
    Remote { url: String, credentials: String },
}

/// A remote MCP server. `credentials`, for a server that takes them, are sent
/// as a bearer token.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct McpServer {
    pub url: String,
    pub credentials: Option<String>,
}

/// The state of a harness capability that hasn't run yet: its VM is shut down,
/// and it has read none of the session's requests.
impl From<HarnessConfiguration> for Value {
    fn from(configuration: HarnessConfiguration) -> Value {
        Value::from(HarnessSave {
            configuration,
            turn: TurnState::default(),
            unanswered: BTreeMap::new(),
        })
    }
}
