//! One channel's host side: its positions, its unacknowledged messages, and the connection its
//! guest end is on.

use std::{collections::VecDeque, future::pending, io};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::{
    io::{AsyncWriteExt, BufReader, ReadHalf, WriteHalf},
    sync::{mpsc, oneshot, watch},
};

use super::{
    ChannelName,
    stream::{LineRead, MAX_LINE, Stream, read_line},
};
use crate::domain::GuestFault;

/// The most messages either side may have sent on a channel that the other hasn't acked.
const WINDOW_MESSAGES: usize = 64;

/// The most bytes of lines either side may have sent on a channel that the other hasn't acked.
const WINDOW_BYTES: usize = 4 * 1024 * 1024;

/// A connection as the router hands it on, its first line read.
pub(super) type Reader = BufReader<Stream>;

/// Where one channel stood at a save.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(super) struct Position {
    acked: u64,
    unacked: VecDeque<Value>,
    received: u64,
}

/// A line as the guest sends it. `body` is absent on an ack-only line.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Incoming {
    seq: u64,
    ack: u64,
    #[serde(default)]
    body: Option<Value>,
}

/// A line as the host sends it.
#[derive(Serialize)]
struct Outgoing<'a> {
    seq: u64,
    ack: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    body: Option<&'a Value>,
}

/// What a link keeps across its guest end's reconnects, and what only the current connection
/// needs.
pub(super) struct Link {
    name: ChannelName,
    reader: Option<BufReader<ReadHalf<Reader>>>,
    writer: Option<WriteHalf<Reader>>,
    /// The part of the guest's next line read so far on this connection.
    line: Vec<u8>,
    /// Bytes waiting to be written on this connection, whole lines only.
    outbox: Vec<u8>,
    /// Whether the guest's ack-only first line has come on this connection.
    handshaken: bool,
    /// The highest `seq` the guest acked, and the messages after it with their line sizes.
    acked: u64,
    unacked: VecDeque<(Value, usize)>,
    unacked_bytes: usize,
    /// The highest `seq` the user has taken, which is what the host acks.
    received: u64,
    /// The highest `seq` passed on to the user's queue. Those after `received` wait in it.
    delivered: u64,
    /// The guest's last `seq` read on this connection, starting from the host's ack when it
    /// connected, since the guest sends again from there.
    read: u64,
    /// The guest's messages not yet passed on to the user's queue, and their line sizes. A new
    /// connection drops them, since the guest sends them again.
    pending: VecDeque<(u64, Value, usize)>,
    pending_bytes: usize,
    /// The `ack` the guest last heard.
    advertised: u64,
    outgoing: mpsc::UnboundedReceiver<Value>,
    incoming: mpsc::Sender<(u64, Value)>,
    /// The `seq` of the message the user took last.
    taken: watch::Receiver<u64>,
}

impl Link {
    /// A link that starts from `position`, before its guest end connects.
    pub(super) fn new(
        name: ChannelName,
        position: Position,
        outgoing: mpsc::UnboundedReceiver<Value>,
        incoming: mpsc::Sender<(u64, Value)>,
        taken: watch::Receiver<u64>,
    ) -> Link {
        let unacked: VecDeque<_> = position
            .unacked
            .into_iter()
            .map(|body| {
                let size = line_size(&body);
                (body, size)
            })
            .collect();

        Link {
            name,
            reader: None,
            writer: None,
            line: Vec::new(),
            outbox: Vec::new(),
            handshaken: false,
            acked: position.acked,
            unacked_bytes: unacked.iter().map(|(_, size)| size).sum(),
            unacked,
            received: position.received,
            delivered: position.received,
            read: position.received,
            pending: VecDeque::new(),
            pending_bytes: 0,
            advertised: position.received,
            outgoing,
            incoming,
            taken,
        }
    }

    /// Moves the channel's messages until the guest breaks the protocol, or until there is
    /// nothing left to move, and answers each request on `captures` with its `Position` between
    /// two steps, so no message moves during a capture. Reading the guest comes first, so a
    /// connection that ended is seen to end before its successor arrives.
    pub(super) async fn run(
        mut self,
        mut sockets: mpsc::Receiver<Reader>,
        mut captures: mpsc::Receiver<oneshot::Sender<Position>>,
    ) -> Result<(), GuestFault> {
        loop {
            let can_number = self.unacked.len() < WINDOW_MESSAGES
                && self.unacked_bytes + MAX_LINE <= WINDOW_BYTES;
            let route = (!self.pending.is_empty()).then(|| self.incoming.clone());
            tokio::select! {
                biased;
                read = read_some(self.reader.as_mut(), &mut self.line) => self.on_read(read)?,
                written = write_some(self.writer.as_mut(), &mut self.outbox),
                    if !self.outbox.is_empty() => {
                    if written.is_err() {
                        self.disconnect();
                    }
                }
                Some(reader) = sockets.recv() => self.connect(reader)?,
                Some(answer) = captures.recv() => {
                    // The caller may have stopped waiting.
                    let _ = answer.send(self.position());
                }
                Ok(()) = self.taken.changed() => self.received = *self.taken.borrow_and_update(),
                permit = reserve(route), if !self.pending.is_empty() => self.deliver(permit),
                Some(body) = self.outgoing.recv(), if can_number => self.number(body),
                else => return Ok(()),
            }
            self.ack_if_due();
        }
    }

    fn sent(&self) -> u64 {
        self.acked + self.unacked.len() as u64
    }

    /// Where the link stands now. A message the guest sent that the user hasn't taken doesn't
    /// count as received, so the guest sends it again after a restore from here.
    fn position(&self) -> Position {
        Position {
            acked: self.acked,
            unacked: self.unacked.iter().map(|(body, _)| body.clone()).collect(),
            received: self.received,
        }
    }

    fn broke(&self, detail: String) -> GuestFault {
        GuestFault::Protocol {
            channel: self.name.0.clone(),
            detail,
        }
    }

    /// Takes the guest's next connection, which may only follow one that ended, and queues the
    /// host's ack-only first line on it.
    fn connect(&mut self, reader: Reader) -> Result<(), GuestFault> {
        if self.reader.is_some() {
            return Err(self.broke("A second connection while one is open".into()));
        }
        let (read, write) = tokio::io::split(reader);
        self.reader = Some(BufReader::new(read));
        self.writer = Some(write);
        self.queue(self.sent(), None);
        self.read = self.received;

        Ok(())
    }

    /// Drops the current connection, and whatever part of a line either side had of it.
    fn disconnect(&mut self) {
        self.reader = None;
        self.writer = None;
        self.line.clear();
        self.outbox.clear();
        self.handshaken = false;
        self.pending.clear();
        self.pending_bytes = 0;
    }

    fn on_read(&mut self, read: io::Result<LineRead>) -> Result<(), GuestFault> {
        match read {
            Ok(LineRead::Line) => {
                let line = std::mem::take(&mut self.line);
                self.take(&line)
            }
            Ok(LineRead::Oversize) => Err(self.broke(format!("A line over {MAX_LINE} bytes"))),
            Ok(LineRead::Closed) | Err(_) => {
                self.disconnect();
                Ok(())
            }
        }
    }

    /// Takes one whole line from the guest: its ack, and its message if it carries one. The
    /// first line on a connection is the guest's ack, after which every unacked message is sent
    /// again.
    fn take(&mut self, line: &[u8]) -> Result<(), GuestFault> {
        let incoming: Incoming = serde_json::from_slice(line)
            .map_err(|error| self.broke(format!("A line that isn't one: {error}")))?;
        if !(self.acked..=self.sent()).contains(&incoming.ack) {
            return Err(self.broke(format!(
                "An ack of {} after {} of the {} sent",
                incoming.ack,
                self.acked,
                self.sent()
            )));
        }
        while self.acked < incoming.ack {
            let (_, size) = self
                .unacked
                .pop_front()
                .expect("Acks stay within what was sent");
            self.unacked_bytes -= size;
            self.acked += 1;
        }

        if !self.handshaken {
            if incoming.body.is_some() {
                return Err(self.broke("A first line that isn't ack-only".into()));
            }
            if incoming.seq < self.received {
                return Err(self.broke(format!(
                    "The guest's end started over at {} below the {} received",
                    incoming.seq, self.received
                )));
            }
            self.handshaken = true;
            let unacked: Vec<_> = self.unacked.iter().map(|(body, _)| body.clone()).collect();
            for (seq, body) in (self.acked + 1..).zip(&unacked) {
                self.queue(seq, Some(body));
            }

            return Ok(());
        }
        let Some(body) = incoming.body else {
            return Ok(());
        };

        if incoming.seq != self.read + 1 {
            return Err(self.broke(format!(
                "Message {} where {} was next",
                incoming.seq,
                self.read + 1
            )));
        }
        self.read = incoming.seq;
        if incoming.seq <= self.delivered {
            // The user's queue has it from an earlier connection.
            return Ok(());
        }
        self.pending_bytes += line.len();
        self.pending.push_back((incoming.seq, body, line.len()));
        if self.pending.len() > WINDOW_MESSAGES || self.pending_bytes > WINDOW_BYTES {
            return Err(self.broke("Messages past the window".into()));
        }

        Ok(())
    }

    /// Passes the oldest pending message on to the user's queue through `permit`, where it
    /// counts as received once the user takes it, or drops it as received when the user is gone.
    fn deliver(&mut self, permit: Option<mpsc::OwnedPermit<(u64, Value)>>) {
        let (seq, body, size) = self
            .pending
            .pop_front()
            .expect("Only pending messages are delivered");
        self.pending_bytes -= size;
        self.delivered = seq;
        match permit {
            Some(permit) => {
                permit.send((seq, body));
            }
            None => self.received = seq,
        }
    }

    /// Numbers `body` as the next message, and sends it if the guest is connected.
    fn number(&mut self, body: Value) {
        let size = line_size(&body);
        self.unacked_bytes += size;
        self.unacked.push_back((body.clone(), size));
        if self.handshaken {
            self.queue(self.sent(), Some(&body));
        }
    }

    /// Acks what the user took once nothing waits for it, or after a quarter of the window.
    fn ack_if_due(&mut self) {
        let unadvertised = self.received - self.advertised;
        let waiting = !self.pending.is_empty() || self.delivered > self.received;
        let due = unadvertised > 0 && (!waiting || unadvertised >= WINDOW_MESSAGES as u64 / 4);
        if self.handshaken && due {
            self.queue(self.sent(), None);
        }
    }

    /// Queues the line for `seq`, carrying `body` or acking only, with the current ack.
    fn queue(&mut self, seq: u64, body: Option<&Value>) {
        if self.writer.is_none() {
            return;
        }
        let line = Outgoing {
            seq,
            ack: self.received,
            body,
        };
        serde_json::to_writer(&mut self.outbox, &line).expect("A line serializes");
        self.outbox.push(b'\n');
        self.advertised = self.received;
    }
}

/// The size a message's line takes against the window: its body and room for the rest.
pub(super) fn line_size(body: &Value) -> usize {
    body.to_string().len() + 64
}

/// Reads more of the next line, or waits forever without a connection.
async fn read_some(
    reader: Option<&mut BufReader<ReadHalf<Reader>>>,
    line: &mut Vec<u8>,
) -> io::Result<LineRead> {
    match reader {
        Some(reader) => read_line(reader, line).await,
        None => pending().await,
    }
}

/// Writes some of `outbox`, removing what was written.
async fn write_some(
    writer: Option<&mut WriteHalf<Reader>>,
    outbox: &mut Vec<u8>,
) -> io::Result<()> {
    let writer = writer.expect("Only a connection's outbox has bytes");
    let written = writer.write(outbox).await?;
    if written == 0 {
        return Err(io::ErrorKind::WriteZero.into());
    }
    outbox.drain(..written);

    Ok(())
}

/// Room in `route` for one message, or `None` when the user is gone.
async fn reserve(
    route: Option<mpsc::Sender<(u64, Value)>>,
) -> Option<mpsc::OwnedPermit<(u64, Value)>> {
    route
        .expect("Only a pending message is reserved for")
        .reserve_owned()
        .await
        .ok()
}
