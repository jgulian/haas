//! The link between a host and its guest. It carries packets, which it never looks inside, across
//! whatever stream the guest connected on, and gives the other end each one whole, once and in
//! order, even when the guest connects again on a new stream.
//!
//! Note: On a stream each end sends frames: a length in four big-endian bytes, then that many
//! bytes of msgpack, `{"seq": n, "ack": n, "packet": <bytes>}`. `seq` numbers an end's packets
//! from 1, `ack` is the highest `seq` the sender has taken from the other end, and an ack-only
//! frame has no `packet`. Each end starts a stream with an ack-only frame, the host first, then
//! sends again every packet after the other's ack. `link.py` is the guest's end.

use std::{collections::VecDeque, future::pending, io};

use bytes::BytesMut;
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadHalf, WriteHalf},
    sync::mpsc,
};
use tokio_util::codec::{FramedRead, LengthDelimitedCodec, LengthDelimitedCodecError};

use crate::domain::Fault;

/// The most bytes in a packet either end sends or accepts.
pub(super) const MAX_PACKET: usize = 64 * 1024;

/// The most bytes of msgpack in a frame: a packet, and room for its numbers.
const MAX_FRAME: usize = MAX_PACKET + 64;

/// The most packets either end may have sent that the other hasn't acked.
const WINDOW: usize = 64;

/// The half of a stream that the guest's frames come out of, each without its length.
type FrameReader<S> = FramedRead<ReadHalf<S>, LengthDelimitedCodec>;

/// A frame as the guest sends it. `packet` is absent on an ack-only frame.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Incoming {
    seq: u64,
    ack: u64,
    #[serde(default, with = "serde_bytes")]
    packet: Option<Vec<u8>>,
}

/// A frame as the host sends it.
#[derive(Serialize)]
struct Outgoing<'a> {
    seq: u64,
    ack: u64,
    #[serde(with = "serde_bytes", skip_serializing_if = "Option::is_none")]
    packet: Option<&'a [u8]>,
}

/// The host's end of the link: what it keeps across the guest's streams, and what only the
/// current stream needs. `S` is anything bytes can be read from and written to.
pub(super) struct Link<S> {
    reader: Option<FrameReader<S>>,
    writer: Option<WriteHalf<S>>,
    /// Bytes waiting to be written on this stream, whole frames only.
    outbox: Vec<u8>,
    /// Whether the guest's ack-only first frame has come on this stream.
    handshaken: bool,
    /// The highest `seq` the guest acked, and the packets sent after it.
    acked: u64,
    unacked: VecDeque<Vec<u8>>,
    /// The highest `seq` taken from the guest, which is what the host acks.
    received: u64,
    /// The guest's last `seq` read on this stream, starting from the host's ack when the stream
    /// came, since the guest sends again from there.
    read: u64,
    /// The `ack` the guest last heard.
    advertised: u64,
    /// The guest's packets that `incoming` hasn't had room for yet.
    ///
    /// Gap: it has no bound, since the host acks a packet when it takes it, so a guest can send
    /// packets faster than `incoming` takes them and fill the host's memory.
    undelivered: VecDeque<Vec<u8>>,
    outgoing: mpsc::Receiver<Vec<u8>>,
    incoming: mpsc::Sender<Vec<u8>>,
}

impl<S: AsyncRead + AsyncWrite> Link<S> {
    /// A link before the guest connects. It sends the guest the packets from `outgoing`, each
    /// at most `MAX_PACKET` bytes, and puts the guest's on `incoming`.
    pub(super) fn new(
        outgoing: mpsc::Receiver<Vec<u8>>,
        incoming: mpsc::Sender<Vec<u8>>,
    ) -> Link<S> {
        Link {
            reader: None,
            writer: None,
            outbox: Vec::new(),
            handshaken: false,
            acked: 0,
            unacked: VecDeque::new(),
            received: 0,
            read: 0,
            advertised: 0,
            undelivered: VecDeque::new(),
            outgoing,
            incoming,
        }
    }

    /// Moves packets over each of `streams` in turn, until the guest breaks the protocol or
    /// nothing takes from `incoming` anymore. Reading the guest comes first, so a stream that
    /// ended is seen to end before its successor arrives.
    pub(super) async fn run(mut self, mut streams: mpsc::Receiver<S>) -> Result<(), Fault> {
        loop {
            tokio::select! {
                biased;
                read = read_some(self.reader.as_mut()) => self.on_read(read)?,
                written = write_some(self.writer.as_mut(), &mut self.outbox),
                    if !self.outbox.is_empty() => {
                    if written.is_err() {
                        self.disconnect();
                    }
                }
                Some(stream) = streams.recv() => self.connect(stream)?,
                room = self.incoming.clone().reserve_owned(),
                    if !self.undelivered.is_empty() => {
                    let Ok(room) = room else {
                        return Ok(());
                    };
                    let packet = self.undelivered.pop_front().expect("A packet is undelivered");
                    room.send(packet);
                }
                Some(packet) = self.outgoing.recv(), if self.unacked.len() < WINDOW => {
                    self.number(packet);
                }
            }
            self.ack_if_due();
        }
    }

    fn sent(&self) -> u64 {
        self.acked + self.unacked.len() as u64
    }

    /// Takes the guest's next stream, which may only follow one that ended, and queues the
    /// host's ack-only first frame on it.
    fn connect(&mut self, stream: S) -> Result<(), Fault> {
        if self.reader.is_some() {
            return Err(Fault::Guest("link: A second connection while one is open"));
        }
        let (reader, writer) = tokio::io::split(stream);
        let frames = LengthDelimitedCodec::builder()
            .max_frame_length(MAX_FRAME)
            .new_codec();
        self.reader = Some(FramedRead::new(reader, frames));
        self.writer = Some(writer);
        self.queue_ack();
        self.read = self.received;

        Ok(())
    }

    /// Drops the current stream, and whatever part of a frame either end had of it.
    fn disconnect(&mut self) {
        self.reader = None;
        self.writer = None;
        self.outbox.clear();
        self.handshaken = false;
    }

    fn on_read(&mut self, read: StreamRead) -> Result<(), Fault> {
        match read {
            StreamRead::Frame(frame) => self.take(&frame),
            StreamRead::Oversize => Err(Fault::Guest("link: A frame over the limit")),
            StreamRead::Closed => {
                self.disconnect();
                Ok(())
            }
        }
    }

    /// Takes one whole frame from the guest: its ack, and its packet if it carries one. The
    /// first frame on a stream is the guest's ack, after which every unacked packet is sent
    /// again.
    fn take(&mut self, frame: &BytesMut) -> Result<(), Fault> {
        let incoming: Incoming = rmp_serde::from_slice(frame)
            .map_err(|_| Fault::Guest("link: Bytes that aren't a frame"))?;
        if !(self.acked..=self.sent()).contains(&incoming.ack) {
            return Err(Fault::Guest(
                "link: An ack of more than was sent, or less than was acked",
            ));
        }
        while self.acked < incoming.ack {
            self.unacked
                .pop_front()
                .expect("Acks stay within what was sent");
            self.acked += 1;
        }

        if !self.handshaken {
            if incoming.packet.is_some() {
                return Err(Fault::Guest("link: A first frame that isn't ack-only"));
            }
            if incoming.seq < self.received {
                return Err(Fault::Guest(
                    "link: The guest's end started over below what was received",
                ));
            }
            self.handshaken = true;
            for seq in self.acked + 1..=self.sent() {
                self.queue_packet(seq);
            }

            return Ok(());
        }
        let Some(packet) = incoming.packet else {
            return Ok(());
        };

        if incoming.seq != self.read + 1 {
            return Err(Fault::Guest("link: A packet out of order"));
        }
        self.read = incoming.seq;
        if incoming.seq <= self.received {
            // It was taken on an earlier stream.
            return Ok(());
        }
        self.received = incoming.seq;
        self.undelivered.push_back(packet);

        Ok(())
    }

    /// Numbers `packet` as the next one, and sends it if the guest is connected.
    fn number(&mut self, packet: Vec<u8>) {
        assert!(packet.len() <= MAX_PACKET, "A packet is cut to fit");
        self.unacked.push_back(packet);
        if self.handshaken {
            self.queue_packet(self.sent());
        }
    }

    /// Acks what was taken since the guest last heard an ack.
    fn ack_if_due(&mut self) {
        if self.handshaken && self.received > self.advertised {
            self.queue_ack();
        }
    }

    /// Queues an ack-only frame with the current ack, if the guest is connected.
    fn queue_ack(&mut self) {
        self.queue(self.sent(), false);
    }

    /// Queues the unacked packet `seq` with the current ack, if the guest is connected.
    fn queue_packet(&mut self, seq: u64) {
        self.queue(seq, true);
    }

    fn queue(&mut self, seq: u64, carries_packet: bool) {
        if self.writer.is_none() {
            return;
        }
        let packet =
            carries_packet.then(|| self.unacked[(seq - self.acked - 1) as usize].as_slice());
        let frame = Outgoing {
            seq,
            ack: self.received,
            packet,
        };
        let start = self.outbox.len();
        self.outbox.extend_from_slice(&[0; 4]);
        rmp_serde::encode::write_named(&mut self.outbox, &frame).expect("A frame is msgpack");
        let length = self.outbox.len() - start - 4;
        assert!(length <= MAX_FRAME, "A packet fits in a frame");
        self.outbox[start..start + 4].copy_from_slice(&(length as u32).to_be_bytes());
        self.advertised = self.received;
    }
}

/// What `read_some` found.
enum StreamRead {
    /// A whole frame's msgpack, without its length.
    Frame(BytesMut),
    /// The guest closed the stream, perhaps in the middle of a frame.
    Closed,
    /// A frame whose length says more than `MAX_FRAME` bytes.
    Oversize,
}

/// Reads the next frame, or waits forever without a stream. Cancelling it loses nothing, since
/// what it read of a frame stays in the reader.
async fn read_some<S: AsyncRead>(reader: Option<&mut FrameReader<S>>) -> StreamRead {
    let Some(reader) = reader else {
        return pending().await;
    };

    match reader.next().await {
        Some(Ok(frame)) => StreamRead::Frame(frame),
        Some(Err(error)) if is_oversize(&error) => StreamRead::Oversize,
        Some(Err(_)) | None => StreamRead::Closed,
    }
}

fn is_oversize(error: &io::Error) -> bool {
    error
        .get_ref()
        .is_some_and(|inner| inner.is::<LengthDelimitedCodecError>())
}

/// Writes some of `outbox`, removing what was written.
async fn write_some<S: AsyncWrite>(
    writer: Option<&mut WriteHalf<S>>,
    outbox: &mut Vec<u8>,
) -> io::Result<()> {
    let writer = writer.expect("Only a stream's outbox has bytes");
    let written = writer.write(outbox).await?;
    if written == 0 {
        return Err(io::ErrorKind::WriteZero.into());
    }
    outbox.drain(..written);

    Ok(())
}
