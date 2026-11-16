//! A channel that crosses a transport, and checkpoints like one within a process.

#[cfg(test)]
mod tests;

use std::future::pending;

use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use checkpoint_queue::{CheckpointState, CheckpointedReceiver, CheckpointedSender};

/// One end of a channel whose other end is across a transport. It sends what comes from
/// `outgoing` into the transport, and puts what comes out of the transport on `incoming`. It
/// trusts the transport to give the other end each `Frame` whole, once and in order.
pub struct Bridge<T> {
    outgoing: CheckpointedReceiver<T>,
    to_transport: mpsc::Sender<Frame<T>>,
    from_transport: mpsc::Receiver<Frame<T>>,
    incoming: CheckpointedSender<T>,
    /// A message taken from `outgoing` that the transport hasn't had room for yet.
    waiting: Option<T>,
    /// Whether the other end's mark came, after which nothing is taken from the transport until
    /// this end checkpoints.
    other_end_marked: bool,
}

impl<T: Clone> Bridge<T> {
    pub fn new(
        outgoing: CheckpointedReceiver<T>,
        to_transport: mpsc::Sender<Frame<T>>,
        from_transport: mpsc::Receiver<Frame<T>>,
        incoming: CheckpointedSender<T>,
    ) -> Bridge<T> {
        Bridge {
            outgoing,
            to_transport,
            from_transport,
            incoming,
            waiting: None,
            other_end_marked: false,
        }
    }

    pub fn open(
        state: BridgeState<T>,
        sender: CheckpointState<T>,
        receiver: CheckpointState<T>,
        to_transport: mpsc::Sender<Frame<T>>,
        from_transport: mpsc::Receiver<Frame<T>>,
    ) -> (CheckpointedSender<T>, CheckpointedReceiver<T>, Bridge<T>) {
        let (to_other_end, outgoing) = checkpoint_queue::open(sender, state.outgoing);
        let (incoming, from_other_end) = checkpoint_queue::open(state.incoming, receiver);
        let bridge = Bridge::new(outgoing, to_transport, from_transport, incoming);

        (to_other_end, from_other_end, bridge)
    }

    /// Moves the channel's messages until either side of it is over. It takes nothing the other
    /// end sent after its checkpoint until this end checkpoints too. Dropping it loses nothing.
    pub async fn run(&mut self) {
        loop {
            tokio::select! {
                room = self.to_transport.clone().reserve_owned(), if self.waiting.is_some() => {
                    let Ok(room) = room else {
                        return;
                    };
                    let message = self.waiting.take().expect("Room is reserved for a message");
                    room.send(Frame::Message(message));
                }
                sent = self.outgoing.receive(), if self.waiting.is_none() => match sent {
                    Some(message) => self.waiting = Some(message),
                    None => return,
                },
                frame = self.from_transport.recv(), if !self.other_end_marked => match frame {
                    Some(frame) => self.take(frame),
                    None => return,
                },
                else => pending::<()>().await,
            }
        }
    }

    /// What this end saves at a checkpoint, called when the sender of `outgoing` checkpoints. A
    /// channel whose two ends carry on from the states of one checkpoint has each message once
    /// and in order, wherever the message was when each end checkpointed. It may wait for the
    /// other end to checkpoint.
    ///
    /// Note: This end's mark goes into the transport after every message it took from
    /// `outgoing`, and the other end's messages are taken up to its mark. So each message sent
    /// before a checkpoint is either across, or still in the `outgoing` this end saves.
    pub async fn checkpoint(&mut self) -> BridgeState<T> {
        let outgoing = self.outgoing.checkpoint();

        let mut marked = false;
        while !marked || !self.other_end_marked {
            tokio::select! {
                room = self.to_transport.clone().reserve_owned(), if !marked => {
                    let room = room.expect("The transport stays up through a checkpoint");
                    let next = match self.waiting.take() {
                        Some(message) => Frame::Message(message),
                        None => {
                            marked = true;
                            Frame::Checkpoint
                        }
                    };
                    room.send(next);
                }
                frame = self.from_transport.recv(), if !self.other_end_marked => {
                    self.take(frame.expect("The other end checkpoints before it's over"));
                }
            }
        }
        self.other_end_marked = false;

        BridgeState {
            outgoing,
            incoming: self.incoming.checkpoint(),
        }
    }

    /// Takes one frame from the other end: its message onto `incoming`, or its mark.
    fn take(&mut self, frame: Frame<T>) {
        match frame {
            Frame::Message(message) => self.incoming.send(message),
            Frame::Checkpoint => self.other_end_marked = true,
        }
    }
}

/// What a bridge sends the other end's bridge. A transport carries it without looking inside.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Frame<T> {
    Message(T),
    Checkpoint,
}

/// What a bridge saves at a checkpoint. Whoever keeps it doesn't look inside.
#[derive(Serialize, Deserialize)]
pub struct BridgeState<T> {
    outgoing: CheckpointState<T>,
    incoming: CheckpointState<T>,
}
