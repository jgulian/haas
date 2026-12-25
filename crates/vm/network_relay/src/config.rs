use std::net::Ipv4Addr;

use serde::{Deserialize, Serialize};
use smoltcp::wire::{Ipv4Cidr, Ipv4Packet};

use crate::gateway;
use crate::route::Route;
use crate::session_network::{self, NextHop, PREFIX_LENGTH, SessionNetwork};

/// Configuration for [`crate::NetworkRelay`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NetworkRelayConfig {
    /// The same assignments on every relay, or the default shared subnet.
    pub network: Option<SessionNetwork>,
    /// The hosts the guest reaches outside its session's network, through the
    /// relay's gateway, by their names, over HTTP and HTTPS. Empty by default,
    /// which keeps the guest inside.
    pub allowed_hosts: Vec<String>,
    /// Where the gateway forwards the HTTP requests the guest sends to port 80
    /// of HaaS Control. Empty by default.
    pub routes: Vec<Route>,
}

impl NetworkRelayConfig {
    /// The guest's address and connected prefix, used for both Linux setup
    /// and source validation.
    pub(super) fn interface(&self, instance: usize) -> Option<Ipv4Cidr> {
        Some(match &self.network {
            Some(network) => {
                Ipv4Cidr::new(*network.addresses.get(&instance)?, network.prefix_length)
            }
            None => Ipv4Cidr::new(session_network::address(instance)?, PREFIX_LENGTH),
        })
    }

    /// The HaaS Control address, where the gateway serves its routes, and DNS to
    /// guests with outbound access.
    pub fn haas_control(&self) -> Ipv4Addr {
        self.network
            .as_ref()
            .map_or(gateway::ADDRESS, |network| network.haas_control)
    }

    /// Drops packets with a foreign source and resolves local destinations
    /// against the configured assignments or the default addressing rule.
    pub(super) fn next_hop(&self, instance: usize, packet: &[u8]) -> Option<NextHop> {
        let ip = Ipv4Packet::new_checked(packet).ok()?;
        let interface = self.interface(instance)?;
        if ip.version() != 4 || ip.src_addr() != interface.address() {
            return None;
        }
        let destination = ip.dst_addr();
        if destination == self.haas_control() || !interface.contains_addr(&destination) {
            return Some(NextHop::Gateway);
        }
        let owner = match &self.network {
            Some(network) => network
                .addresses
                .iter()
                .find_map(|(&id, &address)| (address == destination).then_some(id))?,
            None => session_network::owner(destination)?,
        };

        (owner != instance).then_some(NextHop::Instance(owner))
    }

    /// The route with the longest prefix that takes `path`.
    pub(crate) fn route(&self, path: &str) -> Option<&Route> {
        self.routes
            .iter()
            .filter(|route| route.rest_of(path).is_some())
            .max_by_key(|route| route.path_prefix.trim_end_matches('/').len())
    }

    /// Whether the guest reaches outside its session's network at all.
    pub(crate) fn outbound(&self) -> bool {
        !self.allowed_hosts.is_empty()
    }

    /// Whether `host` is one of the allowed hosts, ignoring case and a trailing
    /// dot. There are no wildcards.
    pub(crate) fn allows(&self, host: &str) -> bool {
        let host = host.strip_suffix('.').unwrap_or(host);

        self.allowed_hosts
            .iter()
            .any(|allowed| allowed.eq_ignore_ascii_case(host))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::{NetworkRelayConfig, NextHop, SessionNetwork};

    #[test]
    fn a_packet_goes_to_the_instance_assigned_its_destination() {
        let config = NetworkRelayConfig {
            network: Some(SessionNetwork {
                haas_control: [192, 168, 1, 1].into(),
                prefix_length: 24,
                addresses: BTreeMap::from([
                    (7, [192, 168, 1, 10].into()),
                    (8, [192, 168, 1, 20].into()),
                ]),
            }),
            ..NetworkRelayConfig::default()
        };
        let packet = [
            0x45, 0, 0, 20, 0, 0, 0, 0, 64, 1, 0, 0, 192, 168, 1, 10, 192, 168, 1, 20,
        ];

        assert!(matches!(
            config.next_hop(7, &packet),
            Some(NextHop::Instance(8))
        ));
        assert!(config.next_hop(8, &packet).is_none());
    }
}
