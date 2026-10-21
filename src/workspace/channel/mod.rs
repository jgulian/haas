//! Guest channels: how the host and programs in a VM's guest send each other messages. Both
//! halves of the protocol live here: the host's side in Rust, and the guest's library,
//! `channel.py`, which images install for their guest programs.
//!
//! Each channel is its own vsock `SOCK_STREAM` connection that a guest program opens to the
//! host, on port = the VM's CID, which a [`VsockDevice`] draws before QEMU starts. The host
//! keeps a [`Connection`] per VM, on which parts of haas declare channels by name and get a
//! [`ChannelEnd`] for each. A channel is declared before its guest program connects.
//!
//! # Wire format
//! Newline-delimited JSON, one line per message, at most [`MAX_LINE`] bytes:
//! `{"seq": n, "ack": n, "body": <any JSON value but null>}`. `seq` numbers a side's messages
//! up from 1, per channel; `ack` is the highest `seq` from the other side the sender has handed
//! to its user. An ack-only line omits `body`, and its `seq` is the sender's last.
//!
//! 1. The guest program opens the connection and sends `{"channel": "<name>"}`. The host routes
//!    it to the channel and sends its ack-only line; the guest answers with its own.
//! 2. Each side then sends again, whole and from their start, every message after the other
//!    side's `ack`, in order. Messages sent later follow.
//! 3. At most [`WINDOW_MESSAGES`] messages and [`WINDOW_BYTES`] bytes of lines are unacked per
//!    direction; a sender waits for acks before numbering more.
//! 4. A side acks with an ack-only line once nothing it received waits for its user, or after
//!    a quarter of the window, whichever comes first; every message carries an ack too.
//!
//! Only whole lines count: a line cut off when a connection ends belongs to that connection,
//! and the next one starts with an empty line buffer on each side.
//!
//! The guest waits for the host's ack-only line before sending its own so it can tell a host
//! that has no record of the channel: one whose `seq` is below what the guest received, or
//! whose `ack` is below what the guest saw acked. That is the host of a VM restored by a new
//! service or lease, and the guest end starts its numbering over, dropping what it hadn't had
//! acked.
//!
//! Anything malformed from the guest ends the VM's channels with an error, the guest-fault
//! path: a line that isn't JSON of this shape or is too long, a `seq` that skips or goes back,
//! an ack of a message never sent or below an earlier ack, a guest end that started over (its
//! last `seq` below what the host received, as when a guest program restarts), an undeclared
//! channel, or a second connection for a channel whose connection is open.
//!
//! # Properties
//! - Within one QEMU process, every message either side sends reaches the other side's user
//!   once, whole and in order, however often the guest program reconnects, and across
//!   checkpoints, which keep the process and its connections.
//!   (`tests/qemu.rs::channel_messages_cross_a_checkpoint_once_whole_and_in_order`)
//! - A restore from a save this service took under the lease it still holds starts each
//!   channel where it stood once the save stopped the guest's CPUs, a position kept only in
//!   memory with the save. Each side's user then gets, once, whole and in order, every message
//!   after the last it had taken by then, with nothing lost. Messages taken after the save
//!   come again, possibly different under the same `seq`, since the restored guest sends again
//!   from its saved state, so a channel's users make each message's effect idempotent by an id
//!   the message carries, recorded where the effect is.
//!   (`channel/tests.rs::a_restore_starts_a_channel_where_it_was_captured_and_takes_later_messages_again`)
//!
//! Not guaranteed: a restore by a new service or under a new lease, as after a restart or a
//! machine failure, clears every channel's messages. The save on disk doesn't record the
//! channels, so the guest end starts over, and messages in flight at the save are lost.
mod link;
mod stream;
#[cfg(test)]
mod tests;

use std::{
    collections::HashMap,
    future::Future,
    io,
    sync::{Arc, Mutex},
};

use anyhow::{Context, Result, anyhow, bail};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use socket2::{Domain, SockAddr, Socket, Type};
use tokio::{
    io::{BufReader, Interest, unix::AsyncFd},
    sync::{mpsc, oneshot, watch},
    task::JoinHandle,
};

use self::{
    link::{Link, Position, Reader},
    stream::{LineRead, Stream, read_line},
};
use stream::MAX_LINE;

/// The most messages either side may have sent on a channel that the other hasn't acked.
const WINDOW_MESSAGES: usize = 64;

/// The most bytes of lines either side may have sent on a channel that the other hasn't acked.
const WINDOW_BYTES: usize = 4 * 1024 * 1024;

/// The vsock address that listens on every CID of the host.
const ANY_CID: u32 = u32::MAX;

/// The lowest CID a VM draws. The host listens on port = CID, and ports below 1024 need
/// `CAP_NET_BIND_SERVICE`.
const LOWEST_CID: u32 = 1024;

/// How many received messages wait for a channel's user before the host stops taking more.
const WAITING_MESSAGES: usize = 16;

/// One VM's vsock device: the CID it drew, whose vsock port the host listens on for the
/// guest's channels. A new launch draws a new CID; a restored guest picks up its new one.
pub(crate) struct VsockDevice {
    cid: u32,
}

impl VsockDevice {
    /// Draws a CID whose port is free on this host and listens on it, handing on every
    /// connection whose peer is that CID, so another guest on the host can't speak for this
    /// one. It listens until the returned receiver is dropped. A CID another VM holds makes
    /// QEMU exit at startup, which is a failed launch.
    ///
    /// # Errors
    /// - The host has no vsock, or binding fails for any reason but a taken port.
    pub(crate) fn listen() -> Result<(Self, mpsc::Receiver<Socket>)> {
        let (cid, socket) = loop {
            let cid = fastrand::u32(LOWEST_CID..ANY_CID);
            let socket = Socket::new(Domain::VSOCK, Type::STREAM, None)
                .context("Open a vsock socket; the host needs the vhost_vsock module")?;
            match socket.bind(&SockAddr::vsock(ANY_CID, cid)) {
                Ok(()) => break (cid, socket),
                Err(error) if error.kind() == io::ErrorKind::AddrInUse => continue,
                Err(error) => return Err(error).context("Bind the guest channels' port"),
            }
        };
        socket.listen(16)?;
        socket.set_nonblocking(true)?;
        let socket = AsyncFd::new(socket)?;
        let (accepted, connections) = mpsc::channel(1);
        tokio::spawn(accept(socket, cid, accepted));

        Ok((Self { cid }, connections))
    }

    /// QEMU's arguments for the device, which QEMU opens `/dev/vhost-vsock` for.
    pub(crate) fn qemu_arguments(&self) -> [String; 2] {
        [
            "-device".into(),
            format!("vhost-vsock-pci,id=vsock0,guest-cid={}", self.cid),
        ]
    }
}

/// Hands every connection to `listener` whose peer is `cid` to `accepted`, until `accepted`
/// is closed.
///
/// # Panics
/// - Accepting fails for a reason the host caused.
async fn accept(listener: AsyncFd<Socket>, cid: u32, accepted: mpsc::Sender<Socket>) {
    loop {
        let connection = tokio::select! {
            connection = listener.async_io(Interest::READABLE, |listener| listener.accept()) => {
                connection
            }
            () = accepted.closed() => return,
        };
        let (socket, peer) = match connection {
            Ok(connection) => connection,
            Err(error) if error.kind() == io::ErrorKind::ConnectionAborted => continue,
            Err(error) => panic!("Accepting on a listening vsock socket never fails: {error}"),
        };
        let peer = peer.as_vsock_address().map(|(peer, _)| peer);
        if peer != Some(cid) {
            tracing::warn!("Refused a guest channel to CID {cid}'s port from {peer:?}");
            continue;
        }

        socket
            .set_nonblocking(true)
            .expect("An accepted socket can be made non-blocking");
        if accepted.send(socket).await.is_err() {
            return;
        }
    }
}

/// Where each of a VM's channels stood at one instant, by name, for a restore to start them
/// from. It lives only in memory, so only a restore by the service that captured it sees it.
#[derive(Clone, Debug, Default)]
pub(crate) struct ChannelPositions(HashMap<String, Position>);

/// One VM's guest channels from the host's side: the task that routes each connection the
/// guest opens to its channel, and each channel's link. Dropping it stops them all.
pub(crate) struct Connection {
    routes: Arc<Mutex<HashMap<String, Route>>>,
    /// Taken once it has ended.
    task: Option<JoinHandle<Result<()>>>,
    faults: mpsc::Sender<anyhow::Error>,
    /// Where each channel declared on it starts.
    restored: ChannelPositions,
}

/// A declared channel's running link: where its connections go, where its position is asked
/// for, and whether its guest end has connected.
struct Route {
    sockets: mpsc::Sender<Reader>,
    captures: mpsc::Sender<oneshot::Sender<Position>>,
    connected: watch::Receiver<bool>,
    task: JoinHandle<()>,
}

impl Connection {
    /// Starts routing the connections `accepted` yields to the channels declared on it, each
    /// starting from its position in `restored`, or from nothing without one.
    pub(crate) fn start(accepted: mpsc::Receiver<Socket>, restored: ChannelPositions) -> Self {
        let (faults, faulted) = mpsc::channel(1);
        let routes = Arc::new(Mutex::new(HashMap::new()));
        let task = tokio::spawn(route(accepted, faulted, routes.clone()));

        Self {
            routes,
            task: Some(task),
            faults,
            restored,
        }
    }

    /// Declares the channel `name` and returns its host end.
    ///
    /// # Panics
    /// - `name` was declared already, or is empty: names are constants, so either is a bug.
    pub(crate) fn declare(&self, name: &'static str) -> ChannelEnd {
        assert!(!name.is_empty(), "A channel has a name");
        let (sockets, sockets_receiver) = mpsc::channel(1);
        let (captures, captures_receiver) = mpsc::channel(1);
        let (connected, connected_receiver) = watch::channel(false);
        let (outgoing, outgoing_receiver) = mpsc::channel(1);
        let (incoming, incoming_receiver) = mpsc::channel(WAITING_MESSAGES);
        let (taken, taken_receiver) = watch::channel(0);
        let position = self.restored.0.get(name).cloned().unwrap_or_default();
        let link = Link::new(
            name.to_owned(),
            position,
            connected,
            outgoing_receiver,
            incoming,
            taken_receiver,
        );
        let faults = self.faults.clone();
        let task = tokio::spawn(async move {
            if let Err(error) = link.run(sockets_receiver, captures_receiver).await {
                let error = error.context(format!("On guest channel {name}"));
                tracing::error!("{error:#}");
                let _ = faults.send(error).await;
            }
        });
        let route = Route {
            sockets,
            captures,
            connected: connected_receiver,
            task,
        };
        let earlier = self.routes.lock().unwrap().insert(name.to_owned(), route);
        assert!(earlier.is_none(), "Channel {name} is declared once");

        ChannelEnd {
            name,
            sender: ChannelSender { outgoing },
            incoming: incoming_receiver,
            taken,
        }
    }

    /// Where each declared channel stands now, as [`ChannelPositions`] for a restore to start
    /// from. Each comes from one answer of its link, between two of the link's steps, so the
    /// capture is atomic per channel. A channel whose link ended on a fault is left out, so a
    /// restore starts it from nothing.
    pub(crate) async fn positions(&self) -> ChannelPositions {
        let captures: Vec<_> = self
            .routes
            .lock()
            .unwrap()
            .iter()
            .map(|(name, route)| (name.clone(), route.captures.clone()))
            .collect();
        let mut positions = HashMap::new();
        for (name, captures) in captures {
            let (answer, position) = oneshot::channel();
            if captures.send(answer).await.is_err() {
                continue;
            }
            if let Ok(position) = position.await {
                positions.insert(name, position);
            }
        }

        ChannelPositions(positions)
    }

    /// Waits until the guest end of the declared channel `name` has connected and sent its
    /// first line.
    ///
    /// # Panics
    /// - `name` isn't declared.
    pub(crate) fn connected(&self, name: &str) -> impl Future<Output = Result<()>> + 'static {
        let mut connected = self.routes.lock().unwrap()[name].connected.clone();

        async move {
            connected
                .wait_for(|connected| *connected)
                .await
                .map_err(|_| anyhow!(ENDED))?;

            Ok(())
        }
    }

    /// Waits for `waiting`, unless the channels end first.
    ///
    /// # Errors
    /// - The guest broke the protocol, or the channels had ended already.
    pub(crate) async fn unless_ended<T>(&mut self, waiting: impl Future<Output = T>) -> Result<T> {
        let task = self.task.as_mut().context(ENDED)?;
        let ended = tokio::select! {
            value = waiting => return Ok(value),
            ended = task => ended,
        };
        self.task = None;

        match ended {
            Ok(Ok(())) => bail!(ENDED),
            Ok(Err(error)) => Err(error.context("The guest broke its channels' protocol")),
            Err(error) => std::panic::resume_unwind(error.into_panic()),
        }
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            task.abort();
        }
        for route in self.routes.lock().unwrap().values() {
            route.task.abort();
        }
    }
}

const ENDED: &str = "The guest channels ended";

/// The first line of every connection: the channel it is for.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Hello {
    channel: String,
}

/// Reads each connection's first line and hands the connection to its channel's link, until a
/// link reports a fault or the guest sends a bad first line. A guest program that connects and
/// never finishes its first line holds up only its own VM's later connections.
///
/// # Errors
/// - The first line isn't a [`Hello`], or names an undeclared channel; a link's fault.
async fn route(
    mut accepted: mpsc::Receiver<Socket>,
    mut faulted: mpsc::Receiver<anyhow::Error>,
    routes: Arc<Mutex<HashMap<String, Route>>>,
) -> Result<()> {
    loop {
        let socket = tokio::select! {
            Some(socket) = accepted.recv() => socket,
            Some(fault) = faulted.recv() => return Err(fault),
            else => return Ok(()),
        };
        let mut reader = BufReader::new(Stream::new(socket));
        let mut line = Vec::new();
        match read_line(&mut reader, &mut line).await {
            Ok(LineRead::Line) => {}
            Ok(LineRead::Oversize) => bail!("A guest channel's first line is too long"),
            Ok(LineRead::Closed) | Err(_) => continue,
        }
        let hello: Hello =
            serde_json::from_slice(&line).context("A guest channel's first line isn't a hello")?;
        let sockets = routes
            .lock()
            .unwrap()
            .get(&hello.channel)
            .map(|route| route.sockets.clone())
            .with_context(|| format!("The guest opened undeclared channel {:?}", hello.channel))?;
        let _ = sockets.send(reader).await;
    }
}

/// Sends on one channel. A clone sends on the same channel.
#[derive(Clone)]
pub struct ChannelSender {
    outgoing: mpsc::Sender<(Value, oneshot::Sender<()>)>,
}

impl ChannelSender {
    /// Sends `body` as one message. It returns once the channel has numbered the message, which
    /// waits only for room in the window; from then on the message reaches the guest once, even
    /// across reconnects.
    ///
    /// # Panics
    /// - `body` serializes to null or to a line longer than [`MAX_LINE`]: channels send large
    ///   data as several messages, so either is a bug.
    ///
    /// # Errors
    /// - The channel ended.
    pub async fn send(&self, body: &impl Serialize) -> Result<()> {
        let body = serde_json::to_value(body).expect("A host message serializes");
        assert!(!body.is_null(), "A message's body is never null");
        assert!(
            body.to_string().len() + 64 <= MAX_LINE,
            "A host message fits in a line"
        );
        let (numbered, sent) = oneshot::channel();
        self.outgoing
            .send((body, numbered))
            .await
            .map_err(|_| anyhow!(ENDED))?;

        sent.await.map_err(|_| anyhow!(ENDED))
    }
}

/// The host end of one channel: it sends messages and receives the guest's, in order.
pub struct ChannelEnd {
    name: &'static str,
    sender: ChannelSender,
    incoming: mpsc::Receiver<(u64, Value)>,
    /// Tells the link the `seq` of the message taken last, which it then acks.
    taken: watch::Sender<u64>,
}

impl ChannelEnd {
    /// A sender for this channel, to send while receiving.
    pub fn sender(&self) -> ChannelSender {
        self.sender.clone()
    }

    /// Sends `body`, as [`ChannelSender::send`] does.
    ///
    /// # Errors
    /// - The channel ended.
    pub async fn send(&self, body: &impl Serialize) -> Result<()> {
        self.sender.send(body).await
    }

    /// The guest's next message, read as `T`. The body is untrusted: one that isn't a `T` is
    /// taken and returned as an error, for the caller to treat as a bad answer from the guest.
    ///
    /// # Errors
    /// - The channel ended, or the message isn't a `T`.
    pub async fn receive<T: DeserializeOwned>(&mut self) -> Result<T> {
        let (seq, body) = self.incoming.recv().await.context(ENDED)?;
        self.taken.send_replace(seq);

        serde_json::from_value(body).with_context(|| {
            format!(
                "The guest's message on {} isn't the expected one",
                self.name
            )
        })
    }
}
