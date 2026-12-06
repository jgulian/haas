//! Relays TCP/HTTP streams between guests and peer machines over the `network` channel.

#[cfg(test)]
mod tests;

mod capability;
mod config;
mod packet;
mod route;

pub use self::{
    capability::NetworkRelay,
    config::NetworkRelayConfig,
    route::{HostPattern, Match, Route},
};
