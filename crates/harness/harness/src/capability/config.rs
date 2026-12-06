use std::collections::HashMap;

use rmpv::Value;
use serde::{Deserialize, Serialize};

pub const ROOT_AGENT_THREAD: u64 = 0;

/// The directory in the workspace VM that an agent works in. It's empty, or holds the session's
/// workspace archive.
pub const WORKSPACE: &str = "/workspace";

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct HarnessConfiguration {
    pub mcp_servers: HashMap<String, McpServer>,
    pub model_request_handler: ModelRequestHandler,
}

/// Where the agent's model calls go, and the credentials they're sent with.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelRequestHandler {
    Remote { url: String, credentials: String },
}

/// A remote MCP server. `credentials`, for a server that takes them, are sent as a bearer token.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct McpServer {
    pub url: String,
    pub credentials: Option<String>,
}

impl From<HarnessConfiguration> for Value {
    fn from(config: HarnessConfiguration) -> Value {
        rmpv::ext::to_value(config).expect("A HarnessConfiguration serializes to msgpack")
    }
}

impl From<Value> for HarnessConfiguration {
    fn from(value: Value) -> HarnessConfiguration {
        rmpv::ext::from_value(value).expect("A capability's state is a HarnessConfiguration")
    }
}
