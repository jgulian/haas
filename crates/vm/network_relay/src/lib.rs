//! Relays TCP/HTTP streams between guests and peer machines over the `network`
//! channel, and IPv4 packets between guests' tun interfaces over the
//! `interface` channel.

#[cfg(test)]
mod tests;

mod capability;
mod config;
mod packet;
mod route;
mod session_network;

pub use self::capability::NetworkRelay;
pub use self::config::NetworkRelayConfig;
pub use self::route::{HostPattern, Match, Route};
pub use self::session_network::address;
