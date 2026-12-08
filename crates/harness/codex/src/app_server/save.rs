use rmpv::Value;
use serde::{Deserialize, Serialize};

use super::config::AppServerConfig;
use super::session::Session;

/// What an [`super::AppServer`] keeps across a checkpoint.
#[derive(Serialize, Deserialize)]
pub(super) struct AppServerSave {
    /// What the app server was configured with.
    pub(super) config: AppServerConfig,
    /// The agent's Codex session.
    pub(super) session: Session,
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
