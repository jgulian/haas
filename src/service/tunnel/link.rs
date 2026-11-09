use std::{
    collections::{HashMap, VecDeque},
    future::pending,
    io,
};

use bytes::{Bytes, BytesMut};
use futures_util::{SinkExt, StreamExt};
use quinn::{Connection, RecvStream, SendStream};
use serde::{Deserialize, Serialize};
use tokio::sync::{
    mpsc::{self, Receiver, UnboundedReceiver, UnboundedSender},
    oneshot,
};
use tokio_util::codec::{FramedRead, FramedWrite, LengthDelimitedCodec};

use super::manager::TunnelStreams;

const WINDOW: usize = 64;

pub(super) enum Outgoing {
    Message(Bytes),
    Request {
        body: Bytes,
        reply: oneshot::Sender<Bytes>,
    },
    Response {
        id: u64,
        body: Bytes,
    },
}

#[derive(Clone, Serialize, Deserialize)]
enum Payload {
    Message(Bytes),
    Request { id: u64, body: Bytes },
    Response { id: u64, body: Bytes },
}

#[derive(Serialize, Deserialize)]
struct Frame {
    seq: u64,
    ack: u64,
    payload: Option<Payload>,
}

pub(super) struct Link {
    connection: Option<Connection>,
    receive: Option<FramedRead<RecvStream, LengthDelimitedCodec>>,
    writer: Option<UnboundedSender<Bytes>>,
    handshaken: bool,
    acked: u64,
    unacked: VecDeque<Payload>,
    received: u64,
    read: u64,
    advertised: u64,
    requested: u64,
    waiting: HashMap<u64, oneshot::Sender<Bytes>>,
    messages: UnboundedSender<Bytes>,
    requests: UnboundedSender<(u64, Bytes)>,
}

impl Link {
    pub(super) fn new(
        messages: UnboundedSender<Bytes>,
        requests: UnboundedSender<(u64, Bytes)>,
    ) -> Link {
        Link {
            connection: None,
            receive: None,
            writer: None,
            handshaken: false,
            acked: 0,
            unacked: VecDeque::new(),
            received: 0,
            read: 0,
            advertised: 0,
            requested: 0,
            waiting: HashMap::new(),
            messages,
            requests,
        }
    }

    pub(super) async fn run(
        mut self,
        connections: Receiver<TunnelStreams>,
        mut outgoing: Receiver<Outgoing>,
    ) {
        let mut connections = Some(connections);
        loop {
            let can_number = self.unacked.len() < WINDOW;
            tokio::select! {
                biased;
                frame = next_frame(self.receive.as_mut()) => match frame {
                    Some(Ok(frame)) => self.take(&frame),
                    Some(Err(_)) | None => {
                        if !self.disconnect() {
                            return;
                        }
                    }
                },
                () = writer_closed(self.writer.as_ref()) => {
                    if !self.disconnect() {
                        return;
                    }
                }
                streams = next_connection(connections.as_mut()) => match streams {
                    Some(streams) => self.connect(streams),
                    None => connections = None,
                },
                outgoing = outgoing.recv(), if can_number => match outgoing {
                    Some(outgoing) => self.number(outgoing),
                    None => return,
                },
                () = self.messages.closed() => return,
            }
            if self.connection.is_none() && connections.is_none() {
                return;
            }
            self.ack_if_due();
        }
    }

    fn sent(&self) -> u64 {
        self.acked + self.unacked.len() as u64
    }

    fn connect(&mut self, streams: TunnelStreams) {
        let (writer, frames) = mpsc::unbounded_channel();
        tokio::spawn(write_frames(streams.send, frames));
        self.connection = Some(streams.connection);
        self.receive = Some(streams.receive);
        self.writer = Some(writer);
        self.handshaken = false;
        self.read = self.received;
        self.queue(self.sent(), None);
    }

    fn disconnect(&mut self) -> bool {
        let connection = self
            .connection
            .take()
            .expect("Only a connected tunnel disconnects");
        self.receive = None;
        self.writer = None;
        self.handshaken = false;

        connection.close_reason().is_some()
    }

    fn take(&mut self, frame: &[u8]) {
        let frame: Frame = rmp_serde::from_slice(frame).expect("The other end sends frames");
        assert!(
            (self.acked..=self.sent()).contains(&frame.ack),
            "The other end acks only what was sent"
        );
        while self.acked < frame.ack {
            self.unacked.pop_front();
            self.acked += 1;
        }

        if !self.handshaken {
            assert!(
                frame.payload.is_none(),
                "The other end's first frame only acks"
            );
            assert!(
                frame.seq >= self.received,
                "The other end keeps what it sent until it's acked"
            );
            self.handshaken = true;
            let unacked: Vec<_> = self.unacked.iter().cloned().collect();
            for (seq, payload) in (self.acked + 1..).zip(unacked) {
                self.queue(seq, Some(payload));
            }

            return;
        }
        let Some(payload) = frame.payload else {
            return;
        };

        assert_eq!(
            frame.seq,
            self.read + 1,
            "The other end sends its payloads in order"
        );
        self.read = frame.seq;
        if frame.seq <= self.received {
            return;
        }
        self.received = frame.seq;
        self.deliver(payload);
    }

    fn deliver(&mut self, payload: Payload) {
        match payload {
            Payload::Message(body) => {
                let _ = self.messages.send(body);
            }
            Payload::Request { id, body } => {
                let _ = self.requests.send((id, body));
            }
            Payload::Response { id, body } => {
                let reply = self
                    .waiting
                    .remove(&id)
                    .expect("A response answers a request this end sent");
                let _ = reply.send(body);
            }
        }
    }

    fn number(&mut self, outgoing: Outgoing) {
        let payload = match outgoing {
            Outgoing::Message(body) => Payload::Message(body),
            Outgoing::Request { body, reply } => {
                self.requested += 1;
                self.waiting.insert(self.requested, reply);
                Payload::Request {
                    id: self.requested,
                    body,
                }
            }
            Outgoing::Response { id, body } => Payload::Response { id, body },
        };
        self.unacked.push_back(payload.clone());
        if self.handshaken {
            self.queue(self.sent(), Some(payload));
        }
    }

    fn ack_if_due(&mut self) {
        if self.handshaken && self.received > self.advertised {
            self.queue(self.sent(), None);
        }
    }

    fn queue(&mut self, seq: u64, payload: Option<Payload>) {
        let Some(writer) = &self.writer else {
            return;
        };
        let frame = Frame {
            seq,
            ack: self.received,
            payload,
        };
        let _ = writer.send(Bytes::from(
            rmp_serde::to_vec_named(&frame).expect("A frame serializes"),
        ));
        self.advertised = self.received;
    }
}

async fn next_frame(
    receive: Option<&mut FramedRead<RecvStream, LengthDelimitedCodec>>,
) -> Option<io::Result<BytesMut>> {
    match receive {
        Some(receive) => receive.next().await,
        None => pending().await,
    }
}

async fn writer_closed(writer: Option<&UnboundedSender<Bytes>>) {
    match writer {
        Some(writer) => writer.closed().await,
        None => pending().await,
    }
}

async fn next_connection(
    connections: Option<&mut Receiver<TunnelStreams>>,
) -> Option<TunnelStreams> {
    match connections {
        Some(connections) => connections.recv().await,
        None => pending().await,
    }
}

async fn write_frames(
    mut send: FramedWrite<SendStream, LengthDelimitedCodec>,
    mut frames: UnboundedReceiver<Bytes>,
) {
    while let Some(frame) = frames.recv().await {
        if send.send(frame).await.is_err() {
            return;
        }
    }
}
