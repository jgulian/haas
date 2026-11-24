use std::collections::VecDeque;

use rmpv::Value;
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot};

use checkpoint_queue::{CheckpointState, CheckpointedReceiver, CheckpointedSender};
use domain::Fault;
use link::link::{Link, LinkState, ProtocolViolation};
use link::splitter;
use stream::Stream;

/// How many packets wait between the channel and its link, each way.
const BETWEEN_LAYERS: usize = 8;

/// What a guest that sends a message that isn't a `[channel_name, value]`
/// envelope has done.
const INVALID_ENVELOPE: ProtocolViolation =
    ProtocolViolation("channel: A message that isn't [channel, value]");

/// The host side of the single multiplexed link to one guest.
pub struct Channel {
    outgoing: CheckpointedReceiver<(String, Value)>,
    unsent: VecDeque<Vec<u8>>,
    to_link: mpsc::Sender<Vec<u8>>,
    link: Link<Stream>,
    from_link: mpsc::Receiver<Vec<u8>>,
    unjoined: Vec<u8>,
    incoming: CheckpointedSender<(String, Value)>,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct ChannelState {
    to_guest: (
        CheckpointState<(String, Value)>,
        CheckpointState<(String, Value)>,
    ),
    unsent: VecDeque<Vec<u8>>,
    link: LinkState,
    unjoined: Vec<u8>,
    from_guest: (
        CheckpointState<(String, Value)>,
        CheckpointState<(String, Value)>,
    ),
}

impl Channel {
    /// Creates the host side of the multiplexed link and returns `(channel,
    /// to_guest, from_guest)` carrying `(channel_name, value)`.
    pub fn new(
        state: Option<ChannelState>,
    ) -> (
        Channel,
        CheckpointedSender<(String, Value)>,
        CheckpointedReceiver<(String, Value)>,
    ) {
        let (to_link, from_channel) = mpsc::channel(BETWEEN_LAYERS);
        let (to_channel, from_link) = mpsc::channel(BETWEEN_LAYERS);
        let (to_guest, from_guest, unsent, link, unjoined) = match state {
            Some(state) => (
                checkpoint_queue::open(state.to_guest.0, state.to_guest.1),
                checkpoint_queue::open(state.from_guest.0, state.from_guest.1),
                state.unsent,
                Some(state.link),
                state.unjoined,
            ),
            None => (
                checkpoint_queue::channel(),
                checkpoint_queue::channel(),
                VecDeque::new(),
                None,
                Vec::new(),
            ),
        };
        let (to_guest, outgoing) = to_guest;
        let (incoming, from_guest) = from_guest;
        let channel = Channel {
            outgoing,
            unsent,
            to_link,
            link: Link::new(link, from_channel, to_channel),
            from_link,
            unjoined,
            incoming,
        };

        (channel, to_guest, from_guest)
    }

    /// Moves `(channel_name, value)` messages between the checkpointed queues
    /// and `streams` until `stop` fires, `streams` ends, or the guest
    /// breaks the protocol.
    pub async fn run(
        &mut self,
        streams: &mut mpsc::Receiver<Stream>,
        mut stop: oneshot::Receiver<()>,
    ) -> Result<(), Fault> {
        loop {
            tokio::select! {
                _ = &mut stop => return Ok(()),
                linked = self.link.run(streams) => {
                    return linked.map_err(|ProtocolViolation(broken)| Fault::Guest(broken));
                }
                Some((channel, message)) = self.outgoing.receive(), if self.unsent.is_empty() => {
                    let envelope = Value::Array(vec![Value::from(channel), message]);
                    self.unsent.extend(splitter::cut(&envelope));
                }
                room = self.to_link.clone().reserve_owned(), if !self.unsent.is_empty() => {
                    let room = room.expect("A channel has its link");
                    let packet = self.unsent.pop_front().expect("A packet is unsent");
                    room.send(packet);
                }
                Some(packet) = self.from_link.recv() => {
                    self.join(&packet)
                        .map_err(|ProtocolViolation(broken)| Fault::Guest(broken))?;
                }
            }
        }
    }

    fn join(&mut self, packet: &[u8]) -> Result<(), ProtocolViolation> {
        self.unjoined.extend_from_slice(packet);
        if let Some(envelope) = splitter::take_message(&mut self.unjoined)? {
            let (channel, message) = decode_envelope(envelope)?;
            self.incoming.send((channel, message));
        }

        Ok(())
    }

    pub fn checkpoint(&mut self) -> Result<ChannelState, Fault> {
        let to_guest = (self.outgoing.checkpoint(), self.outgoing.checkpoint());
        let link = self.link.checkpoint();
        while let Ok(packet) = self.from_link.try_recv() {
            self.join(&packet)
                .map_err(|ProtocolViolation(broken)| Fault::Guest(broken))?;
        }
        let from_guest = (self.incoming.checkpoint(), self.incoming.checkpoint());

        Ok(ChannelState {
            to_guest,
            unsent: self.unsent.clone(),
            link,
            unjoined: self.unjoined.clone(),
            from_guest,
        })
    }
}

/// Unpacks a `[channel_name, value]` array sent by `channel.py`.
fn decode_envelope(envelope: Value) -> Result<(String, Value), ProtocolViolation> {
    let Value::Array(items) = envelope else {
        return Err(INVALID_ENVELOPE);
    };
    let mut items = items.into_iter();
    let (Some(name), Some(message), None) = (items.next(), items.next(), items.next()) else {
        return Err(INVALID_ENVELOPE);
    };
    let Value::String(name) = name else {
        return Err(INVALID_ENVELOPE);
    };
    let Some(name) = name.into_str() else {
        return Err(INVALID_ENVELOPE);
    };

    Ok((name, message))
}
