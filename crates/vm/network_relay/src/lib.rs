//! Relays IPv4 packets between guests' tun interfaces over the `interface`
//! channel, and carries guests' HTTP and HTTPS connections and DNS queries
//! for the hosts they're allowed out from the worker.

#[cfg(test)]
mod tests;

mod capability;
mod config;
mod dns;
mod gateway;
mod requested_host;
mod session_network;

pub use self::capability::NetworkRelay;
pub use self::config::NetworkRelayConfig;
pub use self::session_network::{SessionNetwork, address};
