mod local;
mod relay;
pub(crate) mod socket;

use anyhow::Result;
use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::mpsc;

pub use local::LocalNetworkManager;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct NetworkSessionId(pub u64);

#[async_trait]
pub trait NetworkManager: Send + Sync {
    async fn create(&self) -> Result<NetworkSessionId>;

    async fn attach(&self, session: NetworkSessionId) -> Result<NetworkAttachment>;

    async fn close(&self, session: NetworkSessionId) -> Result<()>;
}

/// Worker endpoint. Each message is one complete network frame.
pub struct NetworkAttachment {
    pub outbound: mpsc::Sender<Bytes>,
    pub inbound: mpsc::Receiver<Bytes>,
}

/// Relay endpoint, retained across worker attachments.
pub struct NetworkSession {
    pub id: NetworkSessionId,
    pub outbound: mpsc::Receiver<Bytes>,
    pub inbound: mpsc::Sender<Bytes>,
}

impl NetworkSession {
    /// Relay guest IPv4 TCP connections until the manager closes this session.
    pub async fn run(self) -> Result<()> {
        relay::run(self).await
    }
}

#[cfg(test)]
#[path = "../../tests/autogen/network.rs"]
mod tests;
