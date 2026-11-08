//! One channel's host side: its unacknowledged messages, and the connection its guest end is on.

use std::{collections::VecDeque, future::pending, io};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::{
    io::{AsyncWriteExt, BufReader, ReadHalf, WriteHalf},
    sync::mpsc,
};

use super::{
    checkpointed_spsc::{CheckpointedReceiver, CheckpointedSender, Sent},
    stream::{LineRead, MAX_LINE, Stream, read_line},
};
use crate::domain::GuestFault;

/// The most messages either side may have sent on a channel that the other hasn't acked.
const WINDOW_MESSAGES: usize = 64;

/// The most bytes of lines either side may have sent on a channel that the other hasn't acked.
const WINDOW_BYTES: usize = 4 * 1024 * 1024;

/// A connection as the router hands it on, its first line read.
pub(super) type Reader = BufReader<Stream>;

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
    name: String,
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
    /// The highest `seq` passed on to the user's queue, which is what the host acks.
    received: u64,
    /// The guest's last `seq` read on this connection, starting from the host's ack when it
    /// connected, since the guest sends again from there.
    read: u64,
    /// The `ack` the guest last heard.
    advertised: u64,
    outgoing: CheckpointedReceiver<Value>,
    incoming: CheckpointedSender<Value>,
}

impl Link {
    /// A link before its guest end connects.
    pub(super) fn new(
        name: String,
        outgoing: CheckpointedReceiver<Value>,
        incoming: CheckpointedSender<Value>,
    ) -> Link {
        Link {
            name,
            reader: None,
            writer: None,
            line: Vec::new(),
            outbox: Vec::new(),
            handshaken: false,
            acked: 0,
            unacked: VecDeque::new(),
            unacked_bytes: 0,
            received: 0,
            read: 0,
            advertised: 0,
            outgoing,
            incoming,
        }
    }

    /// Moves the channel's messages until the guest breaks the protocol, or until there is
    /// nothing left to move. Reading the guest comes first, so a connection that ended is seen
    /// to end before its successor arrives.
    pub(super) async fn run(
        mut self,
        mut sockets: mpsc::Receiver<Reader>,
    ) -> Result<(), GuestFault> {
        loop {
            let can_number = self.unacked.len() < WINDOW_MESSAGES
                && self.unacked_bytes + MAX_LINE <= WINDOW_BYTES;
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
                Some(sent) = self.outgoing.receive(), if can_number => match sent {
                    Sent::Message(body) => self.number(body),
                    Sent::Checkpoint => unreachable!("Nothing checkpoints a channel yet"),
                },
                else => return Ok(()),
            }
            self.ack_if_due();
        }
    }

    fn sent(&self) -> u64 {
        self.acked + self.unacked.len() as u64
    }

    /// Takes the guest's next connection, which may only follow one that ended, and queues the
    /// host's ack-only first line on it.
    fn connect(&mut self, reader: Reader) -> Result<(), GuestFault> {
        if self.reader.is_some() {
            return Err(GuestFault(format!(
                "{}: A second connection while one is open",
                self.name
            )));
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
    }

    fn on_read(&mut self, read: io::Result<LineRead>) -> Result<(), GuestFault> {
        match read {
            Ok(LineRead::Line) => {
                let line = std::mem::take(&mut self.line);
                self.take(&line)
            }
            Ok(LineRead::Oversize) => Err(GuestFault(format!(
                "{}: A line over {MAX_LINE} bytes",
                self.name
            ))),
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
        let incoming: Incoming = serde_json::from_slice(line).map_err(|error| {
            GuestFault(format!("{}: A line that isn't one: {error}", self.name))
        })?;
        if !(self.acked..=self.sent()).contains(&incoming.ack) {
            return Err(GuestFault(format!(
                "{}: An ack of {} after {} of the {} sent",
                self.name,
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
                return Err(GuestFault(format!(
                    "{}: A first line that isn't ack-only",
                    self.name
                )));
            }
            if incoming.seq < self.received {
                return Err(GuestFault(format!(
                    "{}: The guest's end started over at {} below the {} received",
                    self.name, incoming.seq, self.received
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
            return Err(GuestFault(format!(
                "{}: Message {} where {} was next",
                self.name,
                incoming.seq,
                self.read + 1
            )));
        }
        self.read = incoming.seq;
        if incoming.seq <= self.received {
            // The user's queue has it from an earlier connection.
            return Ok(());
        }
        self.received = incoming.seq;
        // Gap: the user's queue has no bound, so a guest can send messages faster than the user
        // takes them and fill the host's memory.
        self.incoming.send(body);

        Ok(())
    }

    /// Numbers `body` as the next message, and sends it if the guest is connected.
    fn number(&mut self, body: Value) {
        assert!(!body.is_null(), "A message's body is never null");
        let size = line_size(&body);
        assert!(size <= MAX_LINE, "A host message fits in a line");
        self.unacked_bytes += size;
        self.unacked.push_back((body.clone(), size));
        if self.handshaken {
            self.queue(self.sent(), Some(&body));
        }
    }

    /// Acks what was received since the guest last heard an ack.
    fn ack_if_due(&mut self) {
        if self.handshaken && self.received > self.advertised {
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
fn line_size(body: &Value) -> usize {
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
