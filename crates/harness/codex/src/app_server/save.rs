use rmpv::Value;
use serde::{Deserialize, Serialize};

use super::agent::Agent;
use super::config::AppServerConfig;
use harness::History;

/// What an [`super::AppServer`] keeps across a checkpoint.
#[derive(Serialize, Deserialize)]
pub(super) struct AppServerSave {
    /// What the app server was configured with.
    pub(super) config: AppServerConfig,
    /// What the host proves itself to the app server with.
    pub(super) token: String,
    /// The agent the app server runs.
    pub(super) agent: Agent,
    /// How much of the agent's history is in the database.
    pub(super) history: History,
}

impl From<AppServerSave> for Value {
    fn from(save: AppServerSave) -> Value {
        rmpv::ext::to_value(save).expect("An AppServerSave serializes to msgpack")
    }
}

impl From<Value> for AppServerSave {
    fn from(value: Value) -> AppServerSave {
        rmpv::ext::from_value(value).expect("An app server capability's state is an AppServerSave")
    }
}
