//! The workspace service's tunnel listener, through which the API carries a client's tunnel to
//! the workspaces this service holds, and the protocol the API speaks to it. Start at
//! [`Tunnels`]; [`TunnelHeader`] opens each connection. It imports the network capability's
//! [`Relay`] and the database's ids.
//!
//! Advertising this listener on each workspace the service claims. The workspace's holder keeps
//! one relay handle for the whole lease, registered here, and the relay of each VM it starts
//! binds that handle, so tunnel connections reach whichever VM runs:
//!
//! [`advertise_listener.mmd`](diagram:src/workspace/capabilities/network/tunnel/diagrams/advertise_listener.mmd)
//!
//! Holding a workspace's tunnel. The client may open the control websocket before or after a
//! workspace service claims the workspace: the API waits until a lease advertises an endpoint.
//!
//! [`hold_tunnel.mmd`](diagram:src/workspace/capabilities/network/tunnel/diagrams/hold_tunnel.mmd)
//!
//! Each connection the guest opens to a routed address, while a client holds the tunnel:
//!
//! [`guest_connection.mmd`](diagram:src/workspace/capabilities/network/tunnel/diagrams/guest_connection.mmd)
//!
//! Each connection the client opens into the guest. It needs no control connection.
//!
//! [`client_connection.mmd`](diagram:src/workspace/capabilities/network/tunnel/diagrams/client_connection.mmd)
//!
//! A save pauses the guest's CPUs, but preparing the network capability for it leaves the relay
//! running, so the tunnel's connections stall and then carry on:
//!
//! [`save_pauses_connections.mmd`](diagram:src/workspace/capabilities/network/tunnel/diagrams/save_pauses_connections.mmd)
//!
//! The relay's connections aren't part of the save, so a guest restored from it by another
//! holder finds the connections it had open reset.
//!
//! Hibernating ends the tunnel's connections, and the client's control websocket waits for the
//! workspace's next holder. Holding the tunnel doesn't wake the workspace.
//!
//! [`hibernate_and_wake.mmd`](diagram:src/workspace/capabilities/network/tunnel/diagrams/hibernate_and_wake.mmd)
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

use super::relay_handle::{Relay, Routed, TunnelStream};
use crate::database::WorkspaceId;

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
    /// The listener, whose bound address holders advertise on their leases.
    listener: Arc<TcpListener>,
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
    /// Listens on `listen`, for [`Tunnels::serve`]. Holders advertise the address it bound, so
    /// port 0 picks a free port.
    ///
    /// # Errors
    /// - The address can't be bound.
    #[instrument(skip_all)]
    pub(super) async fn bind(listen: SocketAddr) -> Result<Self> {
        let listener = TcpListener::bind(listen)
            .await
            .with_context(|| format!("Listen for tunnels on {listen}"))?;

        Ok(Self {
            listener: Arc::new(listener),
            held: Arc::default(),
        })
    }

    /// The address the listener bound.
    pub(super) fn address(&self) -> SocketAddr {
        self.listener
            .local_addr()
            .expect("A bound listener has a local address")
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

    /// Serves connections on the listener, each on its own task, until the listener fails.
    ///
    /// # Errors
    /// - Accepting a connection fails.
    pub(super) async fn serve(&self) -> Result<()> {
        loop {
            let (socket, _) = self.listener.accept().await?;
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
