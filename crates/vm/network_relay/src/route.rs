use serde::{Deserialize, Serialize};

/// A rule matching guest HTTP requests on `127.0.0.1:8080` and forwarding the
/// stream to `port` inside `machine` through its [`crate::NetworkRelay`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Route {
    pub matches: Match,
    pub machine: usize,
    pub port: u16,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Match {
    Connect { host: HostPattern, port: u16 },
    Path(String),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum HostPattern {
    Exact(String),
    Subdomains(String),
}
