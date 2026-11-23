use std::collections::VecDeque;

use rmpv::Value;
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot};

use super::stream::Stream;
use checkpoint_queue::{CheckpointState, CheckpointedReceiver, CheckpointedSender};
use link::link::{Link, LinkState, ProtocolViolation};
use link::splitter;

/// How many packets wait between a channel and its link, each way.
const BETWEEN_LAYERS: usize = 8;

pub(super) struct Channel {
    outgoing: CheckpointedReceiver<Value>,
    unsent: VecDeque<Vec<u8>>,
    to_link: mpsc::Sender<Vec<u8>>,
    link: Link<Stream>,
    from_link: mpsc::Receiver<Vec<u8>>,
    unjoined: Vec<u8>,
    incoming: CheckpointedSender<Value>,
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct ChannelState {
    to_guest: (CheckpointState<Value>, CheckpointState<Value>),
    unsent: VecDeque<Vec<u8>>,
    link: LinkState,
    unjoined: Vec<u8>,
    from_guest: (CheckpointState<Value>, CheckpointState<Value>),
}

pub(super) struct ChannelCheckpoint {
    pub(super) saved: oneshot::Sender<ChannelState>,
    pub(super) resumed: oneshot::Receiver<()>,
}

impl Channel {
    pub(super) fn open(
        state: Option<ChannelState>,
    ) -> (
        CheckpointedSender<Value>,
        CheckpointedReceiver<Value>,
        Channel,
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

        (to_guest, from_guest, channel)
    }

    pub(super) async fn run(
        mut self,
        mut streams: mpsc::Receiver<Stream>,
        mut checkpoints: mpsc::Receiver<ChannelCheckpoint>,
    ) -> Result<(), ProtocolViolation> {
        loop {
            tokio::select! {
                linked = self.link.run(&mut streams) => return linked,
                Some(message) = self.outgoing.receive(), if self.unsent.is_empty() => {
                    self.unsent.extend(splitter::cut(&message));
                }
                room = self.to_link.clone().reserve_owned(), if !self.unsent.is_empty() => {
                    let room = room.expect("A channel has its link");
                    let packet = self.unsent.pop_front().expect("A packet is unsent");
                    room.send(packet);
                }
                Some(packet) = self.from_link.recv() => self.join(&packet)?,
                Some(checkpoint) = checkpoints.recv() => {
                    let state = self.checkpoint()?;
                    let _ = checkpoint.saved.send(state);
                    let _ = checkpoint.resumed.await;
                }
            }
        }
    }

    fn join(&mut self, packet: &[u8]) -> Result<(), ProtocolViolation> {
        self.unjoined.extend_from_slice(packet);
        if let Some(message) = splitter::take_message(&mut self.unjoined)? {
            self.incoming.send(message);
        }

        Ok(())
    }

    fn checkpoint(&mut self) -> Result<ChannelState, ProtocolViolation> {
        let to_guest = (self.outgoing.checkpoint(), self.outgoing.checkpoint());
        let link = self.link.checkpoint();
        while let Ok(packet) = self.from_link.try_recv() {
            self.join(&packet)?;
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
