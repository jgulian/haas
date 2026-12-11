use std::collections::BTreeMap;
use std::net::Ipv4Addr;

use rmpv::Value;
use serde::{Deserialize, Serialize};

use crate::route::Route;

/// Configuration for [`crate::NetworkRelay`]: the routes installed on the guest
/// proxy, and the addresses of the guest's tun interface and its peers.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NetworkRelayConfig {
    pub routes: Vec<Route>,
    /// Each IPv4 address on the instance's network, with the instance that
    /// owns it. The instance's own addresses are on its tun interface, and it
    /// reaches the others through their owners' relays.
    pub addresses: BTreeMap<Ipv4Addr, usize>,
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

    /// The instance that `packet`, which the guest of `instance` wrote to its
    /// tun interface, goes to: the owner of its destination address. It goes
    /// nowhere unless it's an IPv4 packet from one of `instance`'s addresses to
    /// another instance's.
    pub(crate) fn next_hop(&self, instance: usize, packet: &[u8]) -> Option<usize> {
        let header = packet.get(..20)?;
        if header[0] >> 4 != 4 {
            return None;
        }

        let source: [u8; 4] = header[12..16]
            .try_into()
            .expect("An IPv4 header has a 4-byte source address");
        let destination: [u8; 4] = header[16..20]
            .try_into()
            .expect("An IPv4 header has a 4-byte destination address");
        if self.addresses.get(&Ipv4Addr::from(source)) != Some(&instance) {
            return None;
        }
        let owner = *self.addresses.get(&Ipv4Addr::from(destination))?;

        (owner != instance).then_some(owner)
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
