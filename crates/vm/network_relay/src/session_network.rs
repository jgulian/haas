use std::collections::{BTreeMap, BTreeSet};
use std::net::Ipv4Addr;

use serde::{Deserialize, Serialize};
use smoltcp::wire::Ipv4Cidr;

/// The session's one IPv4 subnet, defined by the HaaS Control interface
/// and its prefix length. Only listed instances have an address.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionNetwork {
    pub haas_control: Ipv4Addr,
    pub prefix_length: u8,
    pub addresses: BTreeMap<usize, Ipv4Addr>,
}

impl SessionNetwork {
    /// All interfaces, including HaaS Control, own distinct unicast host
    /// addresses on the same subnet.
    pub(super) fn check(&self) {
        let subnet = Ipv4Cidr::new(self.haas_control, self.prefix_length).network();
        let mut assigned = BTreeSet::new();
        for address in self.addresses.values().chain([&self.haas_control]) {
            assert!(assigned.insert(address), "Each interface owns its address");
            assert!(
                subnet.contains_addr(address)
                    && !address.is_loopback()
                    && !address.is_multicast()
                    && !address.is_unspecified()
                    && !address.is_broadcast()
                    && (self.prefix_length >= 31 || *address != subnet.address())
                    && Some(*address) != subnet.broadcast(),
                "A session interface has a usable address on its subnet"
            );
        }
    }
}

/// The default subnet is 10.0.0.0/24.
pub(crate) const PREFIX_LENGTH: u8 = 24;

/// The address of `instance` on the default network, 10.0.0.N for instance
/// N. Instances past 254 need an explicit assignment.
pub fn address(instance: usize) -> Option<Ipv4Addr> {
    let host = u8::try_from(instance).ok()?;

    (1..=254)
        .contains(&host)
        .then(|| Ipv4Addr::new(10, 0, 0, host))
}

/// The instance whose [`address`] is `address`, if there is one.
// TODO: The default network cannot check whether the instance exists.
pub(super) fn owner(address: Ipv4Addr) -> Option<usize> {
    let [10, 0, 0, host] = address.octets() else {
        return None;
    };

    (1..=254).contains(&host).then_some(usize::from(host))
}

/// Where a packet a guest wrote to its tun interface goes.
pub(crate) enum NextHop {
    /// The instance that owns the packet's destination address.
    Instance(usize),
    /// HaaS Control or a host outside the subnet.
    Gateway,
}
