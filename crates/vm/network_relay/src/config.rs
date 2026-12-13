use rmpv::Value;
use serde::{Deserialize, Serialize};

/// Configuration for [`crate::NetworkRelay`], which has nothing to configure.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NetworkRelayConfig {}

impl From<NetworkRelayConfig> for Value {
    fn from(config: NetworkRelayConfig) -> Value {
        rmpv::ext::to_value(config).expect("A NetworkRelayConfig serializes to msgpack")
    }
}

impl From<Value> for NetworkRelayConfig {
    fn from(value: Value) -> NetworkRelayConfig {
        rmpv::ext::from_value(value).expect("A capability's state is a NetworkRelayConfig")
    }
}
