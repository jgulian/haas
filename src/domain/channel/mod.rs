//! The sequence-and-acknowledgement protocol between a domain's host and its guest, and where each
//! channel stands for a save.
//!
//! Note: Each channel is one stream connection its guest program opens, which sends
//! `{"channel": "<name>"}` first. Then each side sends newline-delimited JSON lines,
//! `{"seq": n, "ack": n, "body": <message>}`. `seq` numbers a side's messages from 1, `ack` is the
//! highest `seq` the sender's user has taken from the other side, and an ack-only line has no
//! `body`. Each side starts a connection with an ack-only line, the host first, then sends again
//! every message after the other's ack. `channel.py` is the guest's side.

mod link;
mod stream;
pub(super) mod unix;
pub(super) mod vsock;

use std::{collections::HashMap, future::Future, sync::Mutex};

use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use socket2::Socket;
use tokio::{
    io::BufReader,
    sync::{mpsc, oneshot, watch},
    task::JoinHandle,
};

use self::{
    link::{Link, Position, Reader, line_size},
    stream::{LineRead, MAX_LINE, Stream, read_line},
};
use super::{GuestFault, PROGRAMS, shell::GuestShell};

/// How many of the guest's messages wait for a channel's user before the host stops taking more.
const WAITING_MESSAGES: usize = 16;

/// The host side of every channel to one guest.
pub(super) struct Channels {
    /// One `Link` task per channel, and the task routing connections to them.
    routes: Vec<JoinHandle<()>>,
    /// Each channel's host end, until it's handed out.
    ends: Mutex<HashMap<ChannelName, ChannelEnd>>,
    /// Where each channel's link is asked for its position.
    captures: HashMap<ChannelName, mpsc::Sender<oneshot::Sender<Position>>>,
    /// Where a link or the router sends the fault when the guest breaks the protocol.
    ended: mpsc::UnboundedReceiver<GuestFault>,
}

impl Channels {
    pub(super) async fn install(shell: &mut dyn GuestShell) -> Result<(), GuestFault> {
        let channel = include_str!("channel.py");
        shell
            .write(&format!("{PROGRAMS}/channel.py"), channel.as_bytes())
            .await
    }

    /// Starts every channel in `names`, before the guest can open one, each from its position
    /// in `positions`, or from nothing without one.
    pub(super) fn start(
        connections: GuestConnections,
        names: &[ChannelName],
        positions: &ChannelPositions,
    ) -> Channels {
        let (faults, ended) = mpsc::unbounded_channel();
        let mut routes = Vec::new();
        let mut links = HashMap::new();
        let mut ends = HashMap::new();
        let mut captures = HashMap::new();
        for name in names {
            let (sockets, sockets_in) = mpsc::channel(1);
            let (capture, captures_in) = mpsc::channel(1);
            let (outgoing, outgoing_in) = mpsc::unbounded_channel();
            let (incoming, incoming_in) = mpsc::channel(WAITING_MESSAGES);
            let (taken, taken_in) = watch::channel(0);
            let position = positions.0.get(name).cloned().unwrap_or_default();
            let link = Link::new(name.clone(), position, outgoing_in, incoming, taken_in);
            routes.push(report(link.run(sockets_in, captures_in), faults.clone()));
            links.insert(name.clone(), sockets);
            captures.insert(name.clone(), capture);
            let end = ChannelEnd {
                name: name.clone(),
                outgoing,
                incoming: incoming_in,
                taken,
            };
            let earlier = ends.insert(name.clone(), end);
            assert!(earlier.is_none(), "Channel {name:?} is named once");
        }
        routes.push(report(route(connections, links), faults));

        Channels {
            routes,
            ends: Mutex::new(ends),
            captures,
            ended,
        }
    }

    /// Once per name.
    pub(super) fn end(&self, name: ChannelName) -> ChannelEnd {
        self.ends
            .lock()
            .unwrap()
            .remove(&name)
            .unwrap_or_else(|| panic!("Channel {name:?} is started, and handed out once"))
    }

    /// Resolves when the guest opens it.
    pub(super) async fn connected(&self, name: &ChannelName) {
        unimplemented!()
    }

    /// Only `checkpoint` calls it, with the guest's CPUs stopped, so no channel moves after. A
    /// channel whose link ended on a fault is left out.
    pub(super) async fn positions(&self) -> ChannelPositions {
        let mut positions = HashMap::new();
        for (name, capture) in &self.captures {
            let (answer, position) = oneshot::channel();
            if capture.send(answer).await.is_err() {
                continue;
            }
            if let Ok(position) = position.await {
                positions.insert(name.clone(), position);
            }
        }

        ChannelPositions(positions)
    }

    pub(super) async fn ended(&mut self) -> GuestFault {
        match self.ended.recv().await {
            Some(fault) => fault,
            None => std::future::pending().await,
        }
    }
}

impl Drop for Channels {
    fn drop(&mut self) {
        for route in &self.routes {
            route.abort();
        }
    }
}

/// Runs `work`, and sends its fault to `faults` if it has one.
fn report(
    work: impl Future<Output = Result<(), GuestFault>> + Send + 'static,
    faults: mpsc::UnboundedSender<GuestFault>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        if let Err(fault) = work.await {
            // The channels may be gone.
            let _ = faults.send(fault);
        }
    })
}

/// The first line of every connection: the channel it is for.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Hello {
    channel: String,
}

/// Reads each connection's first line and hands the connection to its channel's link. A guest
/// program that connects and never finishes its first line holds up only its own VM's later
/// connections.
async fn route(
    mut connections: GuestConnections,
    links: HashMap<ChannelName, mpsc::Sender<Reader>>,
) -> Result<(), GuestFault> {
    let broke = |detail: String| GuestFault::Protocol {
        channel: "a first line".into(),
        detail,
    };
    while let Some(socket) = connections.accepted.recv().await {
        let mut reader = BufReader::new(Stream::new(socket));
        let mut line = Vec::new();
        match read_line(&mut reader, &mut line).await {
            Ok(LineRead::Line) => {}
            Ok(LineRead::Oversize) => return Err(broke(format!("Over {MAX_LINE} bytes"))),
            Ok(LineRead::Closed) | Err(_) => continue,
        }
        let hello: Hello = serde_json::from_slice(&line)
            .map_err(|error| broke(format!("Not a hello: {error}")))?;
        let link = links
            .get(&ChannelName(hello.channel.clone()))
            .ok_or_else(|| broke(format!("A channel nobody started: {:?}", hello.channel)))?;
        // The link may have ended on a fault, which it reported.
        let _ = link.send(reader).await;
    }

    Ok(())
}

/// One channel's host end, in order and exactly once.
pub(crate) struct ChannelEnd {
    name: ChannelName,
    outgoing: mpsc::UnboundedSender<Value>,
    incoming: mpsc::Receiver<(u64, Value)>,
    /// Tells the link the `seq` of the message taken last, which it then acks.
    taken: watch::Sender<u64>,
}

impl ChannelEnd {
    /// Sends `message`, numbered once the window has room. From then on it reaches the guest
    /// once, even across reconnects. A channel that ended drops it, and `Channels::ended` says
    /// why.
    pub(super) fn send(&self, message: &impl Serialize) {
        let body = serde_json::to_value(message).expect("A host message serializes");
        assert!(!body.is_null(), "A message's body is never null");
        assert!(
            line_size(&body) <= MAX_LINE,
            "A host message fits in a line"
        );
        // The link may have ended on a fault, which it reported.
        let _ = self.outgoing.send(body);
    }

    pub(super) async fn receive<T: DeserializeOwned>(&mut self) -> Result<T, GuestFault> {
        let broke = |detail: String| GuestFault::Protocol {
            channel: self.name.0.clone(),
            detail,
        };
        let (seq, body) = self
            .incoming
            .recv()
            .await
            .ok_or_else(|| broke("The channel ended".into()))?;
        self.taken.send_replace(seq);

        serde_json::from_value(body)
            .map_err(|error| broke(format!("A message that isn't the expected one: {error}")))
    }
}

/// A channel's name, which the spec gives it.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub(crate) struct ChannelName(pub(super) String);

/// Where each channel stood at a save.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(super) struct ChannelPositions(HashMap<ChannelName, Position>);

/// The connections a guest opens, from its domain's transport.
pub(super) struct GuestConnections {
    accepted: mpsc::Receiver<Socket>,
}
