use rmpv::Value;
use serde::{Deserialize, Serialize};

use crate::NetworkRelayConfig;
use crate::served_connection::SavedConnection;

/// What a [`crate::NetworkRelay`] keeps across a checkpoint.
#[derive(Serialize, Deserialize)]
pub(crate) struct NetworkRelaySave {
    pub(crate) config: NetworkRelayConfig,
    /// The guest's connections to HaaS Control's HTTP port.
    pub(crate) connections: Vec<SavedConnection>,
}

/// The state of a relay that hasn't run yet.
impl From<NetworkRelayConfig> for Value {
    fn from(config: NetworkRelayConfig) -> Value {
        Value::from(NetworkRelaySave {
            config,
            connections: Vec::new(),
        })
    }
}

impl From<NetworkRelaySave> for Value {
    fn from(save: NetworkRelaySave) -> Value {
        rmpv::ext::to_value(save).expect("A NetworkRelaySave serializes to msgpack")
    }
}

impl From<Value> for NetworkRelaySave {
    fn from(value: Value) -> NetworkRelaySave {
        rmpv::ext::from_value(value).expect("A capability's state is a NetworkRelaySave")
    }
}
