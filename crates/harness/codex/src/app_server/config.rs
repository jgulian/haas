use rmpv::Value;
use serde::{Deserialize, Serialize};

/// Configuration for [`super::AppServer`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AppServerConfig {
    pub model: String,
    pub reasoning_effort: Option<open_responses::ReasoningEffort>,
    pub context_window: u64,
    pub mcp_servers: Vec<String>,
}

impl From<AppServerConfig> for Value {
    fn from(config: AppServerConfig) -> Value {
        rmpv::ext::to_value(config).expect("An AppServerConfig serializes to msgpack")
    }
}

impl From<Value> for AppServerConfig {
    fn from(value: Value) -> AppServerConfig {
        rmpv::ext::from_value(value).expect("A capability's state is an AppServerConfig")
    }
}
