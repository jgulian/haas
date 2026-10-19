//! The network capability: a workspace VM reaches the network only through a relay on its own
//! host, attached to the guest's data card, `eth0`. Start at [`Network`]. `relay` terminates
//! the guest's TCP and dials out from the host, as `policy` admits and never to the host
//! itself or the networks around it, or hands it to the workspace's caller; `tunnel` is the relay's side of the caller's tunnel; `socket` carries
//! frames between QEMU and an attachment.
mod policy;
mod relay;
mod socket;
#[cfg(test)]
mod tests;
mod tunnel;

use std::{
    collections::BTreeSet,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    os::fd::{AsRawFd, OwnedFd},
    path::Path,
    sync::Arc,
};

use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use tokio::{process::Command, sync::mpsc};
use tracing::instrument;

use self::socket::SocketAdapter;
use super::{Capability, ResumeFrom};
use crate::workspace::vm::qemu::{Guest, GuestAgent, Nic, SnapshotPurpose};

pub use self::policy::NetworkPolicy;
pub(crate) use self::tunnel::{Relay, Routed, TunnelStream};

/// `eth0`: the data card, through this host's relay. Its slot is the first after the guest
/// agent's controller, as [`Nic`] requires.
pub(crate) const DATA_NIC: Nic = Nic {
    slot: 3,
    mac: "52:54:00:12:34:57",
};

/// Frames buffered in each direction between a VM and its relay.
const CHANNEL_CAPACITY: usize = 64;

/// The data network's addresses. The relay answers as the gateway, which is also the guest's
/// DNS server, and the guest image configures its side with the guest's address.
pub(crate) const GATEWAY: Ipv4Addr = Ipv4Addr::new(192, 0, 2, 1);

pub(crate) const GUEST: Ipv4Addr = Ipv4Addr::new(192, 0, 2, 2);

pub(crate) const PREFIX: u8 = 24;

/// The gateway's IPv6 address, in a unique local prefix. Guests prefer IPv4 over a unique local
/// source for destinations that have both, so they use IPv6 mainly where it's the only way.
pub(crate) const GATEWAY_V6: Ipv6Addr = Ipv6Addr::new(0xfd00, 0, 0, 0, 0, 0, 0, 1);

pub(crate) const GUEST_V6: Ipv6Addr = Ipv6Addr::new(0xfd00, 0, 0, 0, 0, 0, 0, 2);

pub(crate) const PREFIX_V6: u8 = 64;

/// The host file naming its DNS resolvers.
const RESOLV_CONF: &str = "/etc/resolv.conf";

/// The network capability: the data card, `eth0`, through a relay on this host that admits
/// what `policy` admits and hands connections to `routes` to the workspace's caller. Stored as
/// the policy's fields, with the routes beside them when there are any.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Network {
    #[serde(flatten)]
    policy: NetworkPolicy,
    /// Addresses whose connections go to the workspace's caller instead of being dialed from
    /// the host, whatever the policy. Without a caller attached they are reset.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    routes: BTreeSet<SocketAddr>,
}

/// What the network capability keeps in a save: nothing yet, since its relay and adapter run on
/// the host and a restore starts its own. An empty struct, not `()`, which a manifest would
/// store as `null` and read back as no state.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct NetworkState {}

/// This host's provider of the network capability, created once per process as part of its
/// [`CapabilityProvider`](super::CapabilityProvider).
/// It scales with the workspaces on its host: each attachment gets its own relay, which
/// forwards the guest's DNS to the host's resolver.
#[derive(Clone)]
pub struct NetworkManager {
    resolver: SocketAddr,
}

impl Network {
    /// # Errors
    /// - A route's port is 0, or the DNS port, which always reaches the host's resolver.
    pub fn new(policy: NetworkPolicy, routes: Vec<SocketAddr>) -> Result<Self> {
        for route in &routes {
            ensure!(
                route.port() != 0 && route.port() != relay::DNS_PORT,
                "`{route}` can't be routed: its port must be neither 0 nor {}",
                relay::DNS_PORT
            );
        }

        Ok(Self {
            policy,
            routes: routes.into_iter().collect(),
        })
    }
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

    /// Starts a relay for one QEMU process, bound to the workspace's `relay` handle, admitting
    /// the connections `network`'s policy admits and handing those to its routes to the
    /// handle's caller, and returns the VM's end. The relay runs until the attachment is
    /// dropped, which happens when the VM's network adapter closes.
    #[instrument(skip_all)]
    fn attach(&self, network: &Network, relay: &Relay) -> NetworkAttachment {
        let (outbound, from_guest) = mpsc::channel(CHANNEL_CAPACITY);
        let (to_guest, inbound) = mpsc::channel(CHANNEL_CAPACITY);
        tokio::spawn(relay::run(
            from_guest,
            to_guest,
            self.resolver,
            Arc::new(network.policy.clone()),
            network.routes.clone(),
            relay.ends(),
        ));

        NetworkAttachment { outbound, inbound }
    }
}

/// A VM's end of its relay. Each message is one complete Ethernet frame.
struct NetworkAttachment {
    outbound: mpsc::Sender<Bytes>,
    inbound: mpsc::Receiver<Bytes>,
}

/// What the network capability's launch started for one QEMU process: the adapter carrying its
/// frames to and from the relay.
pub(crate) struct NetworkLive {
    adapter: SocketAdapter,
}

impl Capability for Network {
    /// The network goes first before a snapshot and last after a resume, so the guest's other
    /// capabilities always run with it attached.
    const PRIORITY: i32 = 0;

    type Provider = NetworkManager;

    type Live = NetworkLive;

    type Handle = Relay;

    type State = NetworkState;

    /// Starts a relay for this policy, and the adapter carrying its frames, then adds the data
    /// card on the adapter's socket.
    ///
    /// Launching the network capability, each time QEMU starts:
    ///
    /// ```mermaid
    /// sequenceDiagram
    ///     %% title: Launching the network capability
    ///     participant WS as Workspace service
    ///     participant R as Relay
    ///     participant A as Socket adapter
    ///     participant Q as QEMU
    ///     loop each QEMU process started with the network capability
    ///         %% span: capabilities::launch > network::launch
    ///         WS->>WS: launch the network capability [takes {{network::launch}}]
    ///         %% span: network::launch > network::attach
    ///         WS->>R: start a relay task, bound to the workspace's relay handle, that admits what the policy admits and forwards DNS to the host's resolver [takes {{network::attach}}]
    ///         %% span: network::launch > socket::start
    ///         WS->>A: create a socket pair and start the task carrying frames between one end and the relay [takes {{socket::start}}]
    ///         %% span: network::launch > network::attach_data_nic
    ///         WS->>Q: add the data card, eth0, at its fixed slot and MAC, on the pair's other end, which only QEMU inherits [takes {{network::attach_data_nic}}]
    ///     end
    /// ```
    #[instrument(skip_all)]
    fn launch(
        &self,
        provider: &NetworkManager,
        relay: &Relay,
        command: &mut Command,
    ) -> Result<NetworkLive> {
        let attachment = provider.attach(self, relay);
        let (socket, adapter) = SocketAdapter::start(attachment)?;
        attach_data_nic(command, socket);

        Ok(NetworkLive { adapter })
    }

    /// Attaches nothing, however the guest resumed: the data card's state saves with the guest's
    /// memory, and its relay and adapter run on the host.
    ///
    /// Resuming the network capability, each time the guest becomes runnable:
    ///
    /// ```mermaid
    /// sequenceDiagram
    ///     %% title: Resuming the network capability
    ///     participant WS as Workspace service
    ///     loop each time a guest with the network capability becomes runnable
    ///         %% span: capabilities::after_resume > network::after_resume
    ///         WS->>WS: attach nothing [takes {{network::after_resume}}]
    ///     end
    /// ```
    #[instrument(skip_all)]
    async fn after_resume(
        &self,
        _provider: &NetworkManager,
        _live: &mut NetworkLive,
        _from: ResumeFrom,
        _state: NetworkState,
        _guest_agent: &GuestAgent,
        _guest: &Guest,
    ) -> Result<()> {
        Ok(())
    }

    /// Detaches nothing, as for `after_resume`, whatever the snapshot is for, and keeps nothing
    /// for the save.
    ///
    /// Preparing the network capability for a snapshot, before each one:
    ///
    /// ```mermaid
    /// sequenceDiagram
    ///     %% title: Preparing the network capability for a snapshot
    ///     participant WS as Workspace service
    ///     loop each snapshot of a guest with the network capability
    ///         %% span: capabilities::before_snapshot > network::before_snapshot
    ///         WS->>WS: detach nothing [takes {{network::before_snapshot}}]
    ///     end
    /// ```
    #[instrument(skip_all)]
    async fn before_snapshot(
        &self,
        _live: &mut NetworkLive,
        _purpose: SnapshotPurpose,
        _guest_agent: &GuestAgent,
        _guest: &Guest,
    ) -> Result<NetworkState> {
        Ok(NetworkState {})
    }

    /// Closes the adapter, which ends the relay.
    ///
    /// Closing the network capability, each time QEMU stops:
    ///
    /// ```mermaid
    /// sequenceDiagram
    ///     %% title: Closing the network capability
    ///     participant WS as Workspace service
    ///     participant A as Socket adapter
    ///     participant R as Relay
    ///     loop each QEMU process with the network capability that stops
    ///         %% span: capabilities::close > network::close
    ///         WS->>WS: close the network capability, while QEMU still runs [takes {{network::close}}]
    ///         %% span: network::close > socket::close
    ///         WS->>A: abort the adapter's task and wait for it to end [takes {{socket::close}}]
    ///         %% span end: network::close > socket::close
    ///         A->>R: the task's end drops the relay's attachment, so the relay task ends
    ///     end
    /// ```
    #[instrument(skip_all)]
    async fn close(live: NetworkLive) -> Result<()> {
        live.adapter.close().await
    }
}

/// Attaches the data card, `eth0`, to the relay at the other end of `socket`.
///
/// The card uses QEMU's `stream` network, not its `socket` one, though both carry the same
/// length-prefixed frames. QEMU 10.2's `socket` network reads in a handler of the main loop's
/// io_uring monitor, which can call it when the socket has nothing to read, and it then aborts
/// on `assert(size == 0)` in `net_fill_rstate`. The `stream` network waits on a glib watch
/// instead.
#[instrument(skip_all)]
fn attach_data_nic(command: &mut Command, socket: OwnedFd) {
    command.args([
        "-netdev",
        &format!(
            "stream,id=data,addr.type=fd,addr.str={}",
            socket.as_raw_fd()
        ),
        "-device",
        &DATA_NIC.device("data"),
    ]);

    // Only the child clears CLOEXEC; other concurrent spawns cannot inherit this FD.
    unsafe {
        command.pre_exec(move || {
            rustix::io::fcntl_setfd(&socket, rustix::io::FdFlags::empty()).map_err(Into::into)
        });
    }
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
