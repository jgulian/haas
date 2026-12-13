//! Relays IPv4 packets between guests' tun interfaces over the `interface`
//! channel.

#[cfg(test)]
mod tests;

mod capability;
mod config;
mod session_network;

pub use self::capability::NetworkRelay;
pub use self::config::NetworkRelayConfig;
pub use self::session_network::address;
