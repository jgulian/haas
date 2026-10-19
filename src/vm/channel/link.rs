//! One channel's host side: its positions, its unacked messages, and the connection its guest
//! end last opened.
use std::{collections::VecDeque, future::pending, io};

use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::{
    io::{AsyncWriteExt, BufReader, ReadHalf, WriteHalf},
    sync::{mpsc, oneshot, watch},
};

use super::{
    MAX_LINE, WINDOW_BYTES, WINDOW_MESSAGES,
    stream::{LineRead, Stream, read_line},
};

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
    /// The highest `seq` handed to the user, which is what the host acks.
    received: u64,
    /// The guest's messages not yet handed to the user, and their line bytes. A new connection
    /// drops them, since the guest sends them again.
    pending: VecDeque<(u64, Value, usize)>,
    pending_bytes: usize,
    /// The `ack` the guest last heard.
    advertised: u64,
    connected: watch::Sender<bool>,
    outgoing: mpsc::Receiver<(Value, oneshot::Sender<()>)>,
    incoming: mpsc::Sender<Value>,
}

impl Link {
    pub(super) fn new(
        name: String,
        connected: watch::Sender<bool>,
        outgoing: mpsc::Receiver<(Value, oneshot::Sender<()>)>,
        incoming: mpsc::Sender<Value>,
    ) -> Self {
        Self {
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
            pending: VecDeque::new(),
            pending_bytes: 0,
            advertised: 0,
            connected,
            outgoing,
            incoming,
        }
    }

    /// Moves the channel's messages until the guest breaks the protocol, or until there is
    /// nothing left to move. Reading the guest comes first, so a connection that ended is seen
    /// to end before its successor arrives.
    ///
    /// # Errors
    /// - The guest broke the protocol, as the module lists.
    pub(super) async fn run(mut self, mut sockets: mpsc::Receiver<Reader>) -> Result<()> {
        loop {
            let can_number = self.unacked.len() < WINDOW_MESSAGES
                && self.unacked_bytes + MAX_LINE <= WINDOW_BYTES;
            let route = (!self.pending.is_empty()).then(|| self.incoming.clone());
            tokio::select! {
                biased;
                read = read_some(self.reader.as_mut(), &mut self.line) => self.on_read(read)?,
                written = write_some(self.writer.as_mut(), &mut self.outbox),
                    if !self.outbox.is_empty() => {
                    if let Err(error) = written {
                        self.disconnect(&error);
                    }
                }
                Some(reader) = sockets.recv() => self.connect(reader)?,
                permit = reserve(route), if !self.pending.is_empty() => self.deliver(permit),
                Some((body, numbered)) = self.outgoing.recv(), if can_number => {
                    self.number(body, numbered);
                }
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
    ///
    /// # Errors
    /// - The current connection is still open.
    fn connect(&mut self, reader: Reader) -> Result<()> {
        ensure!(
            self.reader.is_none(),
            "the guest opened a second connection while one is open"
        );
        let (read, write) = tokio::io::split(reader);
        self.reader = Some(BufReader::new(read));
        self.writer = Some(write);
        self.queue(self.sent(), None);

        Ok(())
    }

    /// Drops the current connection, and whatever part of a line either side had of it.
    fn disconnect(&mut self, why: &dyn std::fmt::Display) {
        tracing::info!("Guest channel {} disconnected: {why}", self.name);
        self.reader = None;
        self.writer = None;
        self.line.clear();
        self.outbox.clear();
        self.handshaken = false;
        self.pending.clear();
        self.pending_bytes = 0;
    }

    /// # Errors
    /// - The guest sent an oversize line, or a line breaking the protocol.
    fn on_read(&mut self, read: io::Result<LineRead>) -> Result<()> {
        match read {
            Ok(LineRead::Line) => {
                let line = std::mem::take(&mut self.line);
                self.take(&line)
            }
            Ok(LineRead::Oversize) => bail!("the guest sent a line over {MAX_LINE} bytes"),
            Ok(LineRead::Closed) => {
                self.disconnect(&"the guest closed it");
                Ok(())
            }
            Err(error) => {
                self.disconnect(&error);
                Ok(())
            }
        }
    }

    /// Takes one whole line from the guest: its ack, and its message if it carries one. The
    /// first line on a connection is the guest's ack, after which every unacked message is
    /// sent again.
    ///
    /// # Errors
    /// - The line breaks the protocol, as the module lists.
    fn take(&mut self, line: &[u8]) -> Result<()> {
        let incoming: Incoming = serde_json::from_slice(line).context("a line that isn't one")?;
        ensure!(
            (self.acked..=self.sent()).contains(&incoming.ack),
            "the guest acked {} after {} of the {} sent",
            incoming.ack,
            self.acked,
            self.sent()
        );
        while self.acked < incoming.ack {
            let (_, size) = self
                .unacked
                .pop_front()
                .expect("acks stay within what was sent");
            self.unacked_bytes -= size;
            self.acked += 1;
        }

        if !self.handshaken {
            ensure!(
                incoming.body.is_none(),
                "the guest's first message on a connection isn't ack-only"
            );
            ensure!(
                incoming.seq >= self.received,
                "the guest's end started over at {} below the {} received",
                incoming.seq,
                self.received
            );
            self.handshaken = true;
            self.connected.send_replace(true);
            let unacked: Vec<_> = self.unacked.iter().map(|(body, _)| body.clone()).collect();
            for (seq, body) in (self.acked + 1..).zip(&unacked) {
                self.queue(seq, Some(body));
            }

            return Ok(());
        }
        let Some(body) = incoming.body else {
            return Ok(());
        };

        let next = self.received + self.pending.len() as u64 + 1;
        ensure!(
            incoming.seq == next,
            "the guest sent message {} where {next} was next",
            incoming.seq
        );
        self.pending_bytes += line.len();
        self.pending.push_back((incoming.seq, body, line.len()));
        ensure!(
            self.pending.len() <= WINDOW_MESSAGES && self.pending_bytes <= WINDOW_BYTES,
            "the guest sent past the window"
        );

        Ok(())
    }

    /// Hands the oldest pending message to the user through `permit`, or drops it when the user
    /// is gone. It counts as received either way.
    fn deliver(&mut self, permit: Option<mpsc::OwnedPermit<Value>>) {
        let (seq, body, size) = self
            .pending
            .pop_front()
            .expect("Only pending messages are delivered");
        self.pending_bytes -= size;
        self.received = seq;
        if let Some(permit) = permit {
            permit.send(body);
        }
    }

    /// Numbers `body` as the next message, sends it if the guest is connected, and tells the
    /// sender.
    fn number(&mut self, body: Value, numbered: oneshot::Sender<()>) {
        let size = line_size(&body);
        self.unacked_bytes += size;
        self.unacked.push_back((body.clone(), size));
        if self.handshaken {
            self.queue(self.sent(), Some(&body));
        }
        let _ = numbered.send(());
    }

    /// Acks what was handed to the user once nothing is pending, or after a quarter of the
    /// window.
    fn ack_if_due(&mut self) {
        let unadvertised = self.received - self.advertised;
        let due = unadvertised > 0
            && (self.pending.is_empty() || unadvertised >= WINDOW_MESSAGES as u64 / 4);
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

/// Room in `route` for one message, or `None` when the user is gone.
async fn reserve(route: Option<mpsc::Sender<Value>>) -> Option<mpsc::OwnedPermit<Value>> {
    route
        .expect("Only a pending message is reserved for")
        .reserve_owned()
        .await
        .ok()
}
