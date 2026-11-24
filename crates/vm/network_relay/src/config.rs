use rmpv::Value;
use serde::{Deserialize, Serialize};

use crate::route::Route;

/// Configuration for [`crate::NetworkRelay`]: the routes installed on the guest
/// proxy.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NetworkRelayConfig {
    pub routes: Vec<Route>,
}

impl NetworkRelayConfig {
    /// Returns whether a configured route allows opening a stream to `(machine,
    /// port)`.
    pub(crate) fn allows(&self, machine: usize, port: u16) -> bool {
        self.routes
            .iter()
            .any(|route| route.machine == machine && route.port == port)
    }

    /// Returns whether any configured route targets `machine`.
    pub(crate) fn allows_machine(&self, machine: usize) -> bool {
        self.routes.iter().any(|route| route.machine == machine)
    }
}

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
