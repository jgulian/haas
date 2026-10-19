//! The relay's side of its workspace's tunnel to the caller: the streams carried through it,
//! the connections the guest opens to routed addresses, and [`Relay`], the workspace's handle
//! through which the host gives its relays a caller and opens connections into the guest. Start at
//! [`Relay`]. It imports nothing from the rest of the crate.
use std::{
    net::SocketAddr,
    num::NonZeroU16,
    sync::{Arc, Mutex},
};

use anyhow::{Context, Result};
use bytes::Bytes;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::mpsc,
};
use tracing::instrument;

/// Chunks buffered in each direction of a tunnel stream.
const STREAM_CAPACITY: usize = 16;

/// The most bytes one chunk read from a socket carries.
const CHUNK_SIZE: usize = 64 * 1024;

/// Connections into the guest waiting for the relay to open them.
const INBOUND_CAPACITY: usize = 16;

/// One end of a byte stream between a relay and its caller. Each chunk carries bytes; an empty
/// chunk ends its direction, and a direction whose channel closes before that ends the whole
/// stream with a reset.
pub(crate) struct TunnelStream {
    pub(crate) sender: mpsc::Sender<Bytes>,
    pub(crate) receiver: mpsc::Receiver<Bytes>,
}

/// A connection the guest opened to a routed address, for the caller to answer.
pub(crate) struct Routed {
    /// The guest's end of the connection.
    pub(crate) source: SocketAddr,
    /// The routed address the guest dialed.
    pub(crate) destination: SocketAddr,
    pub(crate) stream: TunnelStream,
}

/// Where a relay sends the connections the guest opens to routed addresses.
pub(crate) type Caller = mpsc::Sender<Routed>;

/// A connection the host asks the relay to open to a port on the guest.
pub(super) struct Inbound {
    pub(super) port: NonZeroU16,
    pub(super) stream: TunnelStream,
}

/// The host's handle on a workspace's relay, which its holder keeps across every QEMU process
/// it starts: each process's relay binds to it when it starts, through [`Relay::ends`]. A relay
/// without a caller resets every connection the guest opens to a routed address.
#[derive(Clone)]
pub(crate) struct Relay {
    /// Where connections into the guest go: the current process's relay, or, while none runs,
    /// a closed channel.
    inbound: Arc<Mutex<mpsc::Sender<Inbound>>>,
    caller: Arc<Mutex<Option<Caller>>>,
}

/// The relay's own ends of its [`Relay`] handles.
pub(super) struct RelayEnds {
    pub(super) inbound: mpsc::Receiver<Inbound>,
    pub(super) caller: Arc<Mutex<Option<Caller>>>,
}

impl TunnelStream {
    /// Two connected ends: what one sends, the other receives.
    pub(crate) fn pair() -> (Self, Self) {
        let (to_second, from_first) = mpsc::channel(STREAM_CAPACITY);
        let (to_first, from_second) = mpsc::channel(STREAM_CAPACITY);

        (
            Self {
                sender: to_second,
                receiver: from_second,
            },
            Self {
                sender: to_first,
                receiver: from_first,
            },
        )
    }

    /// Carries this stream over `socket` until both directions end. A reset on either side
    /// resets the other: the stream's channel closes early, or the socket closes with a TCP
    /// reset.
    #[instrument(skip_all)]
    pub(crate) async fn splice(self, socket: TcpStream) {
        let Self {
            sender,
            mut receiver,
        } = self;
        let (mut reader, mut writer) = socket.into_split();
        let from_socket = async {
            let mut buffer = vec![0; CHUNK_SIZE];
            loop {
                let length = reader.read(&mut buffer).await?;
                // An empty chunk at the socket's end ends this direction.
                sender
                    .send(Bytes::copy_from_slice(&buffer[..length]))
                    .await
                    .ok()
                    .context("The stream was reset")?;
                if length == 0 {
                    return anyhow::Ok(());
                }
            }
        };
        let to_socket = async {
            loop {
                let bytes = receiver.recv().await.context("The stream was reset")?;
                if bytes.is_empty() {
                    writer.shutdown().await?;
                    return anyhow::Ok(());
                }
                writer.write_all(&bytes).await?;
            }
        };

        if tokio::try_join!(from_socket, to_socket).is_err() {
            let socket = reader
                .reunite(writer)
                .expect("The halves come from one socket");
            // Closing without lingering sends a reset; a socket that already failed has
            // nothing left to reset.
            let _ = socket.set_zero_linger();
        }
    }
}

impl Default for Relay {
    /// A handle no relay has bound to yet, with no caller.
    fn default() -> Self {
        let (inbound, _) = mpsc::channel(INBOUND_CAPACITY);

        Self {
            inbound: Arc::new(Mutex::new(inbound)),
            caller: Arc::default(),
        }
    }
}

impl Relay {
    /// The ends a newly started relay keeps, which bind this handle to it: connections into the
    /// guest go to it from now on, and it sends the guest's routed connections to this handle's
    /// caller.
    pub(super) fn ends(&self) -> RelayEnds {
        let (inbound, receiver) = mpsc::channel(INBOUND_CAPACITY);
        *self
            .inbound
            .lock()
            .expect("No relay panics while holding its inbound sender") = inbound;

        RelayEnds {
            inbound: receiver,
            caller: self.caller.clone(),
        }
    }

    /// Sends the connections the guest opens to routed addresses from now on to `caller`, or,
    /// without one, resets them.
    pub(crate) fn answer_with(&self, caller: Option<Caller>) {
        *self
            .caller
            .lock()
            .expect("No relay panics while holding its caller") = caller;
    }

    /// Opens a connection from the relay to `port` on the guest, and returns the host's end of
    /// it. A guest that refuses the port resets the stream.
    ///
    /// # Errors
    /// - No relay runs, because the workspace's VM isn't running.
    #[instrument(skip_all)]
    pub(crate) async fn connect(&self, port: NonZeroU16) -> Result<TunnelStream> {
        let (host, relay) = TunnelStream::pair();
        let inbound = self
            .inbound
            .lock()
            .expect("No relay panics while holding its inbound sender")
            .clone();
        inbound
            .send(Inbound {
                port,
                stream: relay,
            })
            .await
            .ok()
            .context("The workspace's VM is no longer running")?;

        Ok(host)
    }
}

impl RelayEnds {
    /// Where the guest's connections to routed addresses go now, if anywhere.
    pub(super) fn caller(&self) -> Option<Caller> {
        self.caller
            .lock()
            .expect("No relay panics while holding its caller")
            .clone()
    }
}
