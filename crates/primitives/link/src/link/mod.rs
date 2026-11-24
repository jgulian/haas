//! A link between the two ends of a transport. It carries packets, which it
//! never looks inside, across whatever stream joins the ends now, and gives the
//! other end each one whole, once and in order, even when a new stream takes
//! the last one's place.
//!
//! Note: On a stream each end sends frames: a length in four big-endian bytes,
//! then that many bytes of msgpack, `{"seq": n, "ack": n, "packet": <bytes>}`.
//! `seq` numbers an end's packets from 1, `ack` is the highest `seq` the sender
//! has taken from the other end, and an ack-only frame has no `packet`. Each
//! end starts a stream with an ack-only frame, which this end sends
//! without waiting for the other's, then sends again every packet after the
//! other's ack. `link.py` is a guest's end.

use std::collections::VecDeque;
use std::future::pending;
use std::io;

use bytes::BytesMut;
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadHalf, WriteHalf};
use tokio::sync::mpsc;
use tokio_util::codec::{FramedRead, LengthDelimitedCodec, LengthDelimitedCodecError};

/// What the other end of a transport did that the transport's protocol doesn't
/// allow. Whoever runs the transport knows who its other end is, and so whether
/// this is a fault or a bug.
#[derive(Debug)]
pub struct ProtocolViolation(pub &'static str);

/// The most bytes in a packet either end sends or accepts.
pub(super) const MAX_PACKET: usize = 64 * 1024;

/// The most bytes of msgpack in a frame: a packet, and room for its numbers.
const MAX_FRAME: usize = MAX_PACKET + 64;

/// The most packets either end may have sent that the other hasn't acked.
const WINDOW: usize = 64;

/// The half of a stream that the other end's frames come out of, each without
/// its length.
type FrameReader<S> = FramedRead<ReadHalf<S>, LengthDelimitedCodec>;

/// A frame as the other end sends it. `packet` is absent on an ack-only frame.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Incoming {
    seq: u64,
    ack: u64,
    #[serde(default, with = "serde_bytes")]
    packet: Option<Vec<u8>>,
}

/// A frame as this end sends it.
#[derive(Serialize)]
struct Outgoing<'a> {
    seq: u64,
    ack: u64,
    #[serde(with = "serde_bytes", skip_serializing_if = "Option::is_none")]
    packet: Option<&'a [u8]>,
}

/// One end of the link: what it keeps across streams, and what only the current
/// stream needs. `S` is anything bytes can be read from and written to.
pub struct Link<S> {
    reader: Option<FrameReader<S>>,
    writer: Option<WriteHalf<S>>,
    /// Bytes waiting to be written on this stream, whole frames only.
    outbox: Vec<u8>,
    /// Whether the other end's ack-only first frame has come on this stream.
    handshaken: bool,
    /// The highest `seq` the other end acked, and the packets sent after it.
    acked: u64,
    unacked: VecDeque<Vec<u8>>,
    /// The highest `seq` taken from the other end, which is what this end acks.
    received: u64,
    /// The other end's last `seq` read on this stream, starting from this end's
    /// ack when the stream came, since the other end sends again from
    /// there.
    read: u64,
    /// The `ack` the other end last heard.
    advertised: u64,
    /// The other end's packets that `incoming` hasn't had room for yet.
    ///
    /// Gap: it has no bound, since this end acks a packet when it takes it, so
    /// the other end can send packets faster than `incoming` takes them and
    /// fill this end's memory.
    undelivered: VecDeque<Vec<u8>>,
    outgoing: mpsc::Receiver<Vec<u8>>,
    incoming: mpsc::Sender<Vec<u8>>,
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub struct LinkState {
    acked: u64,
    unacked: VecDeque<Vec<u8>>,
    received: u64,
    undelivered: VecDeque<Vec<u8>>,
}

impl<S: AsyncRead + AsyncWrite> Link<S> {
    /// A link before its first stream. It sends the other end the packets from
    /// `outgoing`, each at most `MAX_PACKET` bytes, and puts the other
    /// end's on `incoming`.
    pub fn new(
        state: Option<LinkState>,
        outgoing: mpsc::Receiver<Vec<u8>>,
        incoming: mpsc::Sender<Vec<u8>>,
    ) -> Link<S> {
        let state = state.unwrap_or_default();

        Link {
            reader: None,
            writer: None,
            outbox: Vec::new(),
            handshaken: false,
            acked: state.acked,
            unacked: state.unacked,
            received: state.received,
            read: 0,
            advertised: 0,
            undelivered: state.undelivered,
            outgoing,
            incoming,
        }
    }

    pub fn checkpoint(&mut self) -> LinkState {
        while let Ok(packet) = self.outgoing.try_recv() {
            self.number(packet);
        }

        LinkState {
            acked: self.acked,
            unacked: self.unacked.clone(),
            received: self.received,
            undelivered: self.undelivered.clone(),
        }
    }

    /// Moves packets over the newest of `streams`, until the other end breaks
    /// the protocol or nothing takes from `incoming` anymore. It's also
    /// over once its stream ended and `streams` has no more, and by then
    /// `incoming` has every packet it took from the other end.
    pub async fn run(&mut self, streams: &mut mpsc::Receiver<S>) -> Result<(), ProtocolViolation> {
        let mut more_streams = true;

        loop {
            tokio::select! {
                read = read_some(self.reader.as_mut()) => self.on_read(read)?,
                written = write_some(self.writer.as_mut(), &mut self.outbox),
                    if !self.outbox.is_empty() => {
                    if written.is_err() {
                        self.disconnect();
                    }
                }
                stream = streams.recv(), if more_streams => match stream {
                    Some(stream) => self.connect(stream),
                    None => more_streams = false,
                },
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
            if self.reader.is_none() && !more_streams && self.undelivered.is_empty() {
                return Ok(());
            }
            self.ack_if_due();
        }
    }

    fn sent(&self) -> u64 {
        self.acked + self.unacked.len() as u64
    }

    /// Takes the next stream, in place of the current one if that hasn't ended,
    /// and queues this end's ack-only first frame on it.
    fn connect(&mut self, stream: S) {
        self.disconnect();
        let (reader, writer) = tokio::io::split(stream);
        let frames = LengthDelimitedCodec::builder()
            .max_frame_length(MAX_FRAME)
            .new_codec();
        self.reader = Some(FramedRead::new(reader, frames));
        self.writer = Some(writer);
        self.queue_ack();
        self.read = self.received;
    }

    /// Drops the current stream, and whatever part of a frame either end had of
    /// it.
    fn disconnect(&mut self) {
        self.reader = None;
        self.writer = None;
        self.outbox.clear();
        self.handshaken = false;
    }

    fn on_read(&mut self, read: StreamRead) -> Result<(), ProtocolViolation> {
        match read {
            StreamRead::Frame(frame) => self.take(&frame),
            StreamRead::Oversize => Err(ProtocolViolation("link: A frame over the limit")),
            StreamRead::Closed => {
                self.disconnect();
                Ok(())
            }
        }
    }

    /// Takes one whole frame from the other end: its ack, and its packet if it
    /// carries one. The first frame on a stream is the other end's ack,
    /// after which every unacked packet is sent again.
    fn take(&mut self, frame: &BytesMut) -> Result<(), ProtocolViolation> {
        let incoming: Incoming = rmp_serde::from_slice(frame)
            .map_err(|_| ProtocolViolation("link: Bytes that aren't a frame"))?;
        if !(self.acked..=self.sent()).contains(&incoming.ack) {
            return Err(ProtocolViolation(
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
                return Err(ProtocolViolation("link: A first frame that isn't ack-only"));
            }
            if incoming.seq < self.received {
                return Err(ProtocolViolation(
                    "link: The other end started over below what was received",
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
            return Err(ProtocolViolation("link: A packet out of order"));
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

    /// Numbers `packet` as the next one, and sends it if the other end is
    /// connected.
    fn number(&mut self, packet: Vec<u8>) {
        assert!(packet.len() <= MAX_PACKET, "A packet is cut to fit");
        self.unacked.push_back(packet);
        if self.handshaken {
            self.queue_packet(self.sent());
        }
    }

    /// Acks what was taken since the other end last heard an ack.
    fn ack_if_due(&mut self) {
        if self.handshaken && self.received > self.advertised {
            self.queue_ack();
        }
    }

    /// Queues an ack-only frame with the current ack, if the other end is
    /// connected.
    fn queue_ack(&mut self) {
        self.queue(self.sent(), false);
    }

    /// Queues the unacked packet `seq` with the current ack, if the other end
    /// is connected.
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
    /// The stream ended, perhaps in the middle of a frame.
    Closed,
    /// A frame whose length says more than `MAX_FRAME` bytes.
    Oversize,
}

/// Reads the next frame, or waits forever without a stream. Cancelling it loses
/// nothing, since what it read of a frame stays in the reader.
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
