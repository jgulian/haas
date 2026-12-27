//! Relays IPv4 packets between guests' network cards, and carries guests' HTTP
//! and HTTPS connections and DNS queries for the hosts they're allowed out
//! from the worker. It also forwards the guests' requests to their routes.

#[cfg(test)]
mod tests;

mod capability;
mod config;
mod dns;
mod exchange;
mod gateway;
mod guest_stream;
mod requested_host;
mod route;
mod save;
mod served_connection;
mod session_network;

pub use self::capability::NetworkRelay;
pub use self::config::NetworkRelayConfig;
pub use self::guest_stream::GuestStream;
pub use self::route::{Route, RouteCheckpoint};
pub use self::session_network::{SessionNetwork, address};
