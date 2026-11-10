//! A channel that crosses a transport, and checkpoints like one within a process.

#[cfg(test)]
mod tests;

use std::future::pending;

use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use super::checkpoint_queue::{
    CheckpointedReceiver, CheckpointedSender, ReceiverCheckpoint, SenderCheckpoint, Sent,
};

/// One end of a channel whose other end is across a transport. It sends what comes from
/// `outgoing` into the transport, and puts what comes out of the transport on `incoming`. It
/// trusts the transport to give the other end each `Frame` whole, once and in order.
pub(crate) struct Bridge<T> {
    outgoing: CheckpointedReceiver<T>,
    to_transport: mpsc::Sender<Frame<T>>,
    from_transport: mpsc::Receiver<Frame<T>>,
    incoming: CheckpointedSender<T>,
    /// A message taken from `outgoing` that the transport hasn't had room for yet.
    waiting: Option<T>,
    /// Whether `outgoing` gave its sender's mark, after which it gives nothing until this end
    /// checkpoints.
    sender_marked: bool,
    /// Whether the other end's mark came, after which nothing is taken from the transport until
    /// this end checkpoints.
    other_end_marked: bool,
}

impl<T: Clone> Bridge<T> {
    pub(crate) fn new(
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
            sender_marked: false,
            other_end_marked: false,
        }
    }

    /// Moves the channel's messages until either side of it is over. It takes nothing the other
    /// end sent after its checkpoint until this end checkpoints too. Dropping it loses nothing.
    pub(crate) async fn run(&mut self) {
        loop {
            tokio::select! {
                room = self.to_transport.clone().reserve_owned(), if self.waiting.is_some() => {
                    let Ok(room) = room else {
                        return;
                    };
                    let message = self.waiting.take().expect("Room is reserved for a message");
                    room.send(Frame(Sent::Message(message)));
                }
                sent = self.outgoing.receive(),
                    if self.waiting.is_none() && !self.sender_marked => match sent {
                    Some(Sent::Message(message)) => self.waiting = Some(message),
                    Some(Sent::Checkpoint) => self.sender_marked = true,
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
    pub(crate) async fn checkpoint(&mut self) -> BridgeState<T> {
        let outgoing = self.outgoing.checkpoint().await;
        self.sender_marked = false;

        let mut marked = false;
        while !marked || !self.other_end_marked {
            tokio::select! {
                room = self.to_transport.clone().reserve_owned(), if !marked => {
                    let room = room.expect("The transport stays up through a checkpoint");
                    let next = match self.waiting.take() {
                        Some(message) => Sent::Message(message),
                        None => {
                            marked = true;
                            Sent::Checkpoint
                        }
                    };
                    room.send(Frame(next));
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
        match frame.0 {
            Sent::Message(message) => self.incoming.send(message),
            Sent::Checkpoint => self.other_end_marked = true,
        }
    }
}

/// What a bridge sends the other end's bridge. A transport carries it without looking inside.
#[derive(Serialize, Deserialize)]
pub(crate) struct Frame<T>(Sent<T>);

/// What a bridge saves at a checkpoint. Whoever keeps it doesn't look inside.
#[derive(Serialize, Deserialize)]
pub(crate) struct BridgeState<T> {
    outgoing: ReceiverCheckpoint<T>,
    incoming: SenderCheckpoint,
}
