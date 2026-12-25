use rmpv::Value;
use serde::{Deserialize, Serialize};

use crate::NetworkRelayConfig;
use crate::exchange::Exchange;

/// What a [`crate::NetworkRelay`] keeps across a checkpoint.
#[derive(Serialize, Deserialize)]
pub(crate) struct NetworkRelaySave {
    pub(crate) config: NetworkRelayConfig,
    /// The routed requests the guest hadn't been given the reply to.
    pub(crate) exchanges: Vec<Exchange>,
}

/// The state of a relay that hasn't run yet.
impl From<NetworkRelayConfig> for Value {
    fn from(config: NetworkRelayConfig) -> Value {
        Value::from(NetworkRelaySave {
            config,
            exchanges: Vec::new(),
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
