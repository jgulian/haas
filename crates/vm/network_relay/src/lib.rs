//! Relays TCP/HTTP streams between guests and peer machines over the `network`
//! channel.

#[cfg(test)]
mod tests;

mod capability;
mod config;
mod packet;
mod route;

pub use self::capability::NetworkRelay;
pub use self::config::NetworkRelayConfig;
pub use self::route::{HostPattern, Match, Route};
