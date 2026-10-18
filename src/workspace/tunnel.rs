//! The workspace service's tunnel listener, through which the API carries a client's tunnel to
//! the workspaces this service holds, and the protocol the API speaks to it. Start at
//! [`Tunnels`]; [`TunnelHeader`] opens each connection. It imports the network capability's
//! [`Relay`] and the database's ids.
//!
//! Advertising this listener on each workspace the service claims. The workspace's holder keeps
//! one relay handle for the whole lease, registered here, and the relay of each VM it starts
//! binds that handle, so tunnel connections reach whichever VM runs:
//!
//! ```mermaid
//! sequenceDiagram
//!     %% title: Advertising the tunnel listener
//!     participant WS as Workspace service
//!     participant DB as Database
//!     participant R as Relay
//!     %% span: tunnel::bind
//!     WS->>WS: at startup, bind the tunnel listener
//!     loop each workspace the service claims
//!         %% span: workspace::serve > workspace_lease::advertise_tunnel
//!         WS->>DB: register the workspace as held with its relay handle, and advertise the listener's address on its lease
//!         opt the workspace's VM starts
//!             %% span: claim::build | claim::wake
//!             WS->>R: start the VM, whose network capability starts a relay with the routes, bound to the workspace's relay handle
//!         end
//!     end
//! ```
//!
//! Holding a workspace's tunnel. The client may open the control websocket before or after a
//! workspace service claims the workspace: the API waits until a lease advertises an endpoint.
//!
//! ```mermaid
//! sequenceDiagram
//!     %% title: Holding a workspace's tunnel
//!     participant SDK
//!     participant API
//!     participant DB as Database
//!     participant WS as Workspace service
//!     participant R as Relay
//!     %% span: tunnel::hold
//!     SDK->>API: open the control websocket
//!     loop until a lease advertises an endpoint
//!         %% span: tunnel::hold > database::workspace_tunnel
//!         API->>DB: read the lease's tunnel address
//!     end
//!     %% span: tunnel::hold > tunnel::connect
//!     API->>WS: open a control connection
//!     %% span: tunnel::connection > tunnel::control
//!     WS->>R: supersede the workspace's older control connection, and send routed connections to this one
//! ```
//!
//! Each connection the guest opens to a routed address, while a client holds the tunnel:
//!
//! ```mermaid
//! sequenceDiagram
//!     %% title: The guest connecting to a routed address
//!     participant G as Guest
//!     participant R as Relay
//!     participant WS as Workspace service
//!     participant DB as Database
//!     participant API
//!     participant SDK
//!     participant T as The route's target
//!     loop each connection the guest opens to a routed address
//!         Note over G,WS: the relay accepts the guest's connection, skipping the network policy, and hands its stream to the control connection
//!         %% span: tunnel::control > tunnel::announce
//!         WS->>API: keep the stream for STREAM_OPEN_TIMEOUT, and announce it on the control connection and so the control websocket
//!         %% span: tunnel::stream
//!         SDK->>API: open the stream's websocket
//!         %% span: tunnel::stream > database::workspace_tunnel
//!         API->>DB: read the lease's tunnel address
//!         %% span: tunnel::stream > tunnel::connect
//!         API->>WS: open the stream's connection
//!         %% span: tunnel::connection > tunnel::routed
//!         WS->>WS: take the stream the announcement kept
//!         %% span: tunnel::routed > tunnel::splice
//!         WS->>R: carry the stream's bytes both ways until both ends finish
//!         Note over SDK,T: the client connects to the route's address, calls its handler with the stream, or closes the websocket at once when no target answers the route, resetting the guest's connection
//!     end
//! ```
//!
//! Each connection the client opens into the guest. It needs no control connection.
//!
//! ```mermaid
//! sequenceDiagram
//!     %% title: The client connecting to a port on the guest
//!     participant SDK
//!     participant API
//!     participant DB as Database
//!     participant WS as Workspace service
//!     participant R as Relay
//!     participant G as Guest
//!     loop each connection the client opens into the guest
//!         %% span: tunnel::port
//!         SDK->>API: open a websocket to the guest's port
//!         %% span: tunnel::port > database::workspace_tunnel
//!         API->>DB: read the lease's tunnel address
//!         %% span: tunnel::port > tunnel::connect
//!         API->>WS: open a connection naming the port
//!         %% span: tunnel::connection > tunnel::inbound
//!         WS->>WS: find the relay of the workspace's running VM
//!         alt the VM runs
//!             %% span: tunnel::inbound > tunnel::connect
//!             WS->>R: open a connection to the port
//!             Note over R,G: the relay connects from the gateway's address, and the guest accepts or resets it
//!             %% span: tunnel::inbound > tunnel::splice
//!             WS->>R: carry the stream's bytes both ways until both ends finish
//!         else the VM isn't running
//!             Note over API,WS: the connection, and so the websocket, is reset
//!         end
//!     end
//! ```
//!
//! A save pauses the guest's CPUs, but preparing the network capability for it leaves the relay
//! running, so the tunnel's connections stall and then carry on:
//!
//! ```mermaid
//! sequenceDiagram
//!     %% title: A save pausing a tunnel's connections
//!     participant SDK
//!     participant WS as Workspace service
//!     participant R as Relay
//!     participant G as Guest
//!     WS->>G: pause the CPUs for the save
//!     SDK->>R: bytes keep arriving through the API and the tunnel listener
//!     R->>R: hold them until the guest reads, whose window filling holds back the client
//!     WS->>G: start the CPUs again
//!     R->>G: deliver the held bytes
//! ```
//!
//! The relay's connections aren't part of the save, so a guest restored from it by another
//! holder finds the connections it had open reset.
//!
//! Hibernating ends the tunnel's connections, and the client's control websocket waits for the
//! workspace's next holder. Holding the tunnel doesn't wake the workspace.
//!
//! ```mermaid
//! sequenceDiagram
//!     %% title: A tunnel across hibernating and waking
//!     participant SDK
//!     participant API
//!     participant DB as Database
//!     participant WS as Workspace service
//!     participant R as Relay
//!     WS->>R: close the network capability, which ends the relay and resets its connections
//!     WS->>WS: drop the registration, which ends the control connection and the waiting streams
//!     WS->>DB: release the lease
//!     loop while no lease advertises an endpoint
//!         API->>DB: read the lease's tunnel address
//!         SDK->>API: a connection to the guest's port is refused
//!     end
//!     WS->>DB: a request claims the workspace again, here or on another host
//!     WS->>DB: advertise the listener's address on the lease
//!     API->>WS: open a control connection
//!     WS->>R: wake the VM, whose new relay binds the workspace's relay handle, so the control connection reaches it
//! ```
#[cfg(test)]
mod tests;

use std::{
    collections::HashMap,
    net::SocketAddr,
    num::NonZeroU16,
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::{mpsc, oneshot},
    time::{sleep, timeout},
};
use tracing::instrument;

use crate::{
    capabilities::{Relay, Routed, TunnelStream},
    database::WorkspaceId,
};

/// The largest header a connection may open with.
const MAX_HEADER: u32 = 4096;

/// How long a new connection may take to send its header.
const HEADER_TIMEOUT: Duration = Duration::from_secs(10);

/// How long a routed connection waits for the API to open its stream before the guest is
/// reset.
const STREAM_OPEN_TIMEOUT: Duration = Duration::from_secs(10);

/// Routed connections waiting for a control connection to announce them.
const ROUTED_CAPACITY: usize = 16;

/// What a connection to the tunnel listener asks for, sent first as a 4-byte big-endian length
/// and that many bytes of JSON.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TunnelHeader {
    pub(crate) workspace: WorkspaceId,
    pub(crate) open: TunnelOpen,
}

/// What a connection carries after its header.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum TunnelOpen {
    /// The workspace's control connection: the service sends a line of JSON
    /// [`ControlEvent`] for each event. A newer control connection supersedes it.
    Control,
    /// The bytes of a routed connection a control connection announced.
    Stream(u64),
    /// The bytes of a new connection to this port on the guest.
    Port(NonZeroU16),
}

/// An event on a control connection.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(crate) enum ControlEvent {
    /// The guest connected from `source` to the routed address `destination`. Open
    /// [`TunnelOpen::Stream`] with `stream` to carry it.
    Stream {
        stream: u64,
        source: SocketAddr,
        destination: SocketAddr,
    },
    /// A newer control connection took the workspace's tunnel. The service closes this one.
    Superseded,
}

/// This host's tunnel listener and the workspaces it holds, shared by every holder.
#[derive(Clone)]
pub(super) struct Tunnels {
    /// The address the listener bound, which holders advertise on their leases.
    address: SocketAddr,
    held: Arc<Mutex<HashMap<WorkspaceId, TunnelEntry>>>,
}

/// One held workspace's side of its tunnel.
struct TunnelEntry {
    /// The workspace's relay handle, which the relay of each VM its holder starts binds.
    relay: Relay,
    /// The control connection the guest's routed connections go to: its number, and how to tell
    /// it a newer one took its place.
    control: Option<(u64, oneshot::Sender<()>)>,
    /// Routed connections a control connection announced, waiting for their stream.
    waiting: HashMap<u64, TunnelStream>,
    next: u64,
}

/// One holder's registration of its workspace with the tunnel listener. Dropping it closes the
/// workspace's tunnel connections.
pub(super) struct TunnelRegistration {
    held: Arc<Mutex<HashMap<WorkspaceId, TunnelEntry>>>,
    workspace: WorkspaceId,
}

impl TunnelHeader {
    /// Connects to the tunnel listener at `address` and sends this header.
    ///
    /// # Errors
    /// - Connecting fails or outlives [`HEADER_TIMEOUT`], or the socket fails.
    #[instrument(skip_all)]
    pub(crate) async fn connect(&self, address: SocketAddr) -> Result<TcpStream> {
        let mut socket = timeout(HEADER_TIMEOUT, TcpStream::connect(address)).await??;
        let bytes = serde_json::to_vec(self).expect("A header serializes");
        let length = u32::try_from(bytes.len()).expect("A header fits in u32");
        socket.write_all(&length.to_be_bytes()).await?;
        socket.write_all(&bytes).await?;

        Ok(socket)
    }

    /// Reads a header from `socket`.
    ///
    /// # Errors
    /// - The socket fails, or the header is too long or isn't a header.
    async fn read(socket: &mut TcpStream) -> Result<Self> {
        let length = socket.read_u32().await?;
        ensure!(length <= MAX_HEADER, "A tunnel header of {length} bytes");
        let mut bytes = vec![0; length as usize];
        socket.read_exact(&mut bytes).await?;

        Ok(serde_json::from_slice(&bytes)?)
    }
}

impl ControlEvent {
    /// This event as one line of a control connection.
    fn line(&self) -> Vec<u8> {
        let mut line = serde_json::to_vec(self).expect("A control event serializes");
        line.push(b'\n');

        line
    }
}

impl Tunnels {
    /// Listens on `listen`, and returns the listener for [`Tunnels::serve`]. Holders advertise
    /// the address it bound, so port 0 picks a free port.
    ///
    /// # Errors
    /// - The address can't be bound.
    #[instrument(skip_all)]
    pub(super) async fn bind(listen: SocketAddr) -> Result<(Self, TcpListener)> {
        let listener = TcpListener::bind(listen)
            .await
            .with_context(|| format!("Listen for tunnels on {listen}"))?;
        let tunnels = Self {
            address: listener.local_addr()?,
            held: Arc::default(),
        };

        Ok((tunnels, listener))
    }

    pub(super) fn address(&self) -> SocketAddr {
        self.address
    }

    /// Registers `workspace` as held by this service, with its holder's `relay` handle, until
    /// the returned registration drops.
    pub(super) fn hold(&self, workspace: WorkspaceId, relay: Relay) -> TunnelRegistration {
        self.held
            .lock()
            .expect("No tunnel task panics while holding the registry")
            .insert(
                workspace,
                TunnelEntry {
                    relay,
                    control: None,
                    waiting: HashMap::new(),
                    next: 0,
                },
            );

        TunnelRegistration {
            held: self.held.clone(),
            workspace,
        }
    }

    /// Serves connections on `listener`, each on its own task, until the listener fails.
    ///
    /// # Errors
    /// - Accepting a connection fails.
    pub(super) async fn serve(&self, listener: TcpListener) -> Result<()> {
        loop {
            let (socket, _) = listener.accept().await?;
            let tunnels = self.clone();
            tokio::spawn(async move {
                if let Err(error) = tunnels.connection(socket).await {
                    tracing::debug!("Tunnel connection: {error:#}");
                }
            });
        }
    }

    /// Serves one connection, as its header asks. A connection this service can't serve is
    /// reset.
    ///
    /// # Errors
    /// - The header is late or malformed, or the socket fails.
    #[instrument(skip_all)]
    async fn connection(&self, mut socket: TcpStream) -> Result<()> {
        let header = timeout(HEADER_TIMEOUT, TunnelHeader::read(&mut socket)).await??;

        match header.open {
            TunnelOpen::Control => self.control(header.workspace, socket).await,
            TunnelOpen::Stream(stream) => {
                self.routed(header.workspace, stream, socket).await;

                Ok(())
            }
            TunnelOpen::Port(port) => {
                self.inbound(header.workspace, port, socket).await;

                Ok(())
            }
        }
    }

    /// Carries the routed connection a control connection announced as `stream` over
    /// `socket`, or resets `socket` when no such connection waits.
    #[instrument(skip_all)]
    async fn routed(&self, workspace: WorkspaceId, stream: u64, socket: TcpStream) {
        let waiting = self.with_held(workspace, |held| held.waiting.remove(&stream));
        match waiting.flatten() {
            Some(waiting) => waiting.splice(socket).await,
            None => reset(socket),
        }
    }

    /// Carries a new connection to `port` on the workspace's guest over `socket`, or resets
    /// `socket` when the workspace's VM isn't running.
    #[instrument(skip_all)]
    async fn inbound(&self, workspace: WorkspaceId, port: NonZeroU16, socket: TcpStream) {
        let stream = match self.with_held(workspace, |held| held.relay.clone()) {
            Some(relay) => relay.connect(port).await.ok(),
            None => None,
        };
        match stream {
            Some(stream) => stream.splice(socket).await,
            None => reset(socket),
        }
    }

    /// Makes `socket` the workspace's control connection and announces each routed connection
    /// on it, until the API closes it, a newer control connection takes its place, or the
    /// workspace is no longer held.
    ///
    /// # Errors
    /// - The socket fails.
    #[instrument(skip_all)]
    async fn control(&self, workspace: WorkspaceId, socket: TcpStream) -> Result<()> {
        let (caller, mut routed) = mpsc::channel(ROUTED_CAPACITY);
        let (supersede, superseded) = oneshot::channel();
        let Some(id) = self.with_held(workspace, |held| {
            let id = held.next;
            held.next += 1;
            if let Some((_, previous)) = held.control.take() {
                let _ = previous.send(());
            }
            held.relay.answer_with(Some(caller));
            held.control = Some((id, supersede));

            id
        }) else {
            reset(socket);
            return Ok(());
        };

        let (reader, mut writer) = socket.into_split();
        let mut closed = BufReader::new(reader).lines();
        let ended = async {
            tokio::pin!(superseded);
            loop {
                tokio::select! {
                    // Replacing or removing the control connection closes its channel and
                    // also resolves `superseded`, which says which happened.
                    Some(routed) = routed.recv() => {
                        let Some(event) = self.announce(workspace, routed) else {
                            return anyhow::Ok(());
                        };
                        writer.write_all(&event.line()).await?;
                    }
                    result = &mut superseded => {
                        if result.is_ok() {
                            writer.write_all(&ControlEvent::Superseded.line()).await?;
                        }
                        return Ok(());
                    }
                    // The API sends nothing; the connection's end is the API closing it.
                    _ = closed.next_line() => return Ok(()),
                }
            }
        };
        let result = ended.await;

        self.with_held(workspace, |held| {
            if held
                .control
                .as_ref()
                .is_some_and(|(current, ..)| *current == id)
            {
                held.control = None;
                held.relay.answer_with(None);
            }
        });

        result
    }

    /// Keeps `routed`'s stream for the API to open, for [`STREAM_OPEN_TIMEOUT`], and returns
    /// the event announcing it, or `None` once this service no longer holds the workspace.
    #[instrument(skip_all)]
    fn announce(&self, workspace: WorkspaceId, routed: Routed) -> Option<ControlEvent> {
        let stream = self.with_held(workspace, |held| {
            let stream = held.next;
            held.next += 1;
            held.waiting.insert(stream, routed.stream);

            stream
        })?;
        let tunnels = self.clone();
        tokio::spawn(async move {
            sleep(STREAM_OPEN_TIMEOUT).await;
            // Dropping a stream the API never opened resets the guest's connection.
            tunnels.with_held(workspace, |held| held.waiting.remove(&stream));
        });

        Some(ControlEvent::Stream {
            stream,
            source: routed.source,
            destination: routed.destination,
        })
    }

    /// Runs `f` on `workspace`'s registration, or returns `None` when this service doesn't
    /// hold it.
    fn with_held<T>(
        &self,
        workspace: WorkspaceId,
        f: impl FnOnce(&mut TunnelEntry) -> T,
    ) -> Option<T> {
        self.held
            .lock()
            .expect("No tunnel task panics while holding the registry")
            .get_mut(&workspace)
            .map(f)
    }
}

impl Drop for TunnelRegistration {
    fn drop(&mut self) {
        let held = self
            .held
            .lock()
            .expect("No tunnel task panics while holding the registry")
            .remove(&self.workspace);
        if let Some(held) = held {
            held.relay.answer_with(None);
        }
    }
}

/// Closes `socket` with a TCP reset.
fn reset(socket: TcpStream) {
    // A socket that already failed has nothing left to reset.
    let _ = socket.set_zero_linger();
}
