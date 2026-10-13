//! Guest networking: a workspace VM reaches the network only through a relay on its own host.
//! Start at [`NetworkManager::attach`]. `relay` terminates the guest's TCP and dials out from
//! the host, as `policy` admits; `socket` carries frames between QEMU and an attachment.
mod policy;
mod relay;
pub(crate) mod socket;
#[cfg(test)]
mod tests;

use std::{
    net::{IpAddr, SocketAddr},
    path::Path,
    sync::Arc,
};

use anyhow::{Context, Result};
use bytes::Bytes;
use tokio::sync::mpsc;

pub use self::policy::NetworkPolicy;

/// Frames buffered in each direction between a VM and its relay.
const CHANNEL_CAPACITY: usize = 64;

/// The host file naming its DNS resolvers.
const RESOLV_CONF: &str = "/etc/resolv.conf";

/// This host's network service, created once per process and passed to whatever starts VMs.
/// It scales with the workspaces on its host: each attachment gets its own relay, which
/// forwards the guest's DNS to the host's resolver.
#[derive(Clone)]
pub struct NetworkManager {
    resolver: SocketAddr,
}

impl NetworkManager {
    /// Uses the first `nameserver` in the host's `/etc/resolv.conf` as the guests' resolver.
    ///
    /// # Errors
    /// - The file can't be read or names no nameserver.
    pub fn new() -> Result<Self> {
        let path = Path::new(RESOLV_CONF);
        let contents =
            std::fs::read_to_string(path).with_context(|| format!("Read {}", path.display()))?;
        let resolver = nameserver(&contents)
            .with_context(|| format!("{} names no nameserver", path.display()))?;

        Ok(Self {
            resolver: (resolver, relay::DNS_PORT).into(),
        })
    }

    /// Starts a relay for one QEMU process, admitting the connections `policy` admits, and
    /// returns the VM's end. The relay runs until the attachment is dropped, which happens when
    /// the VM's network adapter closes.
    pub fn attach(&self, policy: NetworkPolicy) -> NetworkAttachment {
        let (outbound, from_guest) = mpsc::channel(CHANNEL_CAPACITY);
        let (to_guest, inbound) = mpsc::channel(CHANNEL_CAPACITY);
        tokio::spawn(relay::run(
            from_guest,
            to_guest,
            self.resolver,
            Arc::new(policy),
        ));

        NetworkAttachment { outbound, inbound }
    }
}

/// A VM's end of its relay. Each message is one complete Ethernet frame.
pub struct NetworkAttachment {
    pub(crate) outbound: mpsc::Sender<Bytes>,
    pub(crate) inbound: mpsc::Receiver<Bytes>,
}

/// The first `nameserver` address in a resolv.conf.
fn nameserver(resolv_conf: &str) -> Option<IpAddr> {
    resolv_conf.lines().find_map(|line| {
        let mut words = line.split_whitespace();
        (words.next() == Some("nameserver"))
            .then(|| words.next()?.parse().ok())
            .flatten()
    })
}
