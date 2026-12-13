//! Relays IPv4 packets between guests' tun interfaces over the `interface`
//! channel, and with outbound on, carries guests' TCP connections and DNS
//! queries out from the worker.

#[cfg(test)]
mod tests;

mod capability;
mod config;
mod dns;
mod gateway;
mod session_network;

pub use self::capability::NetworkRelay;
pub use self::config::NetworkRelayConfig;
pub use self::session_network::address;
