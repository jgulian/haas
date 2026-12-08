use rmpv::Value;
use serde::{Deserialize, Serialize};

use super::save::AppServerSave;
use super::session::Session;

/// Configuration for [`super::AppServer`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct AppServerConfig {
    pub model: String,
    pub reasoning_effort: Option<open_responses::ReasoningEffort>,
    pub context_window: u64,
    pub mcp_servers: Vec<String>,
}

/// The state of an app server that hasn't booted yet, so it has no thread.
impl From<AppServerConfig> for Value {
    fn from(config: AppServerConfig) -> Value {
        Value::from(AppServerSave {
            config,
            session: Session::default(),
        })
    }
}
