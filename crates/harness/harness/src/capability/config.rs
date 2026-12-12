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

/// Where the agent's model calls go, the credentials they're sent with, and
/// what a failed call does.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelRequestHandler {
    Remote {
        url: String,
        credentials: String,
        #[serde(default)]
        on_failure: ModelCallFailure,
    },
}

/// What a model call that fails does: one that can't be sent, whose answer
/// can't be read, that the model answers with an error status, or whose answer
/// isn't an Open Responses answer.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelCallFailure {
    /// The session faults with why the call failed: it takes a frozen
    /// checkpoint that carries the fault.
    #[default]
    Fault,
    /// The guest is answered 502 Bad Gateway, so the agent can retry the call.
    BadGateway,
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
            history_end: None,
        })
    }
}
