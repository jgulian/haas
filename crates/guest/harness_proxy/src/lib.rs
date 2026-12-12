//! The harness proxy's messages on the `harness` channel: the guest's
//! [`GuestRequest`]s and the host's [`GuestAnswer`]s, each as `(id, message)`
//! with the ID the proxy waits for the answer under. `haas-harness-proxy` is
//! the guest's end, and the `harness` crate the host's.

use serde::{Deserialize, Serialize};

/// Where the images put `haas-harness-proxy`.
pub const PATH: &str = "/usr/local/bin/haas-harness-proxy";

/// The loopback TCP port `haas-harness-proxy` listens on in the guest.
pub const PORT: u16 = 8081;

/// An HTTP request a program in the guest sent `haas-harness-proxy`.
#[derive(Clone, Serialize, Deserialize)]
pub struct GuestRequest {
    pub method: String,
    /// Its path, with its query.
    pub path: String,
    pub headers: Vec<(String, String)>,
    #[serde(with = "serde_bytes")]
    pub body: Vec<u8>,
}

/// The host's answer to a [`GuestRequest`]: an HTTP status, headers and body.
#[derive(Serialize, Deserialize)]
pub struct GuestAnswer {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    #[serde(with = "serde_bytes")]
    pub body: Vec<u8>,
}
