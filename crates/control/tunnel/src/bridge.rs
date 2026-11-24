//! A channel that crosses a transport, and checkpoints like one within a
//! process.

use std::future::pending;

use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot};

use checkpoint_queue::{CheckpointState, CheckpointedReceiver, CheckpointedSender};

/// One end of a channel whose other end is across a transport. It sends what
/// comes from `outgoing` into the transport, and puts what comes out of the
/// transport on `incoming`. It trusts the transport to give the other end each
/// `Frame` whole, once and in order.
pub(super) struct Bridge<T> {
    outgoing: CheckpointedReceiver<T>,
    to_transport: mpsc::Sender<Frame<T>>,
    from_transport: mpsc::Receiver<Frame<T>>,
    incoming: CheckpointedSender<T>,
    /// A message taken from `outgoing` that the transport hasn't had room for
    /// yet.
    waiting: Option<T>,
    /// Whether the other end's mark came, after which nothing is taken from the
    /// transport until this end checkpoints.
    other_end_marked: bool,
}

impl<T: Clone> Bridge<T> {
    pub(super) fn new(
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

    pub(super) fn open(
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

    pub(super) fn spawn(mut self) -> mpsc::Sender<oneshot::Sender<BridgeState<T>>>
    where
        T: Send + 'static,
    {
        let (checkpoint_requests, mut requested) =
            mpsc::channel::<oneshot::Sender<BridgeState<T>>>(1);

        tokio::spawn(async move {
            loop {
                tokio::select! {
                    () = self.run() => return,
                    Some(saved) = requested.recv() => {
                        let Some(state) = self.checkpoint().await else {
                            return;
                        };
                        let _ = saved.send(state);
                    }
                }
            }
        });

        checkpoint_requests
    }

    /// Moves the channel's messages until either side of it is over. It takes
    /// nothing the other end sent after its checkpoint until this end
    /// checkpoints too. Dropping it loses nothing.
    async fn run(&mut self) {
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

    /// What this end saves at a checkpoint, called when the sender of
    /// `outgoing` checkpoints. A channel whose two ends carry on from the
    /// states of one checkpoint has each message once and in order,
    /// wherever the message was when each end checkpointed. It may wait for the
    /// other end to checkpoint, and gives `None` if the transport ends before
    /// the other end does.
    ///
    /// Note: This end's mark goes into the transport after every message it
    /// took from `outgoing`, and the other end's messages are taken up to
    /// its mark. So each message sent before a checkpoint is either across,
    /// or still in the `outgoing` this end saves.
    async fn checkpoint(&mut self) -> Option<BridgeState<T>> {
        let outgoing = self.outgoing.checkpoint();

        let mut marked = false;
        while !marked || !self.other_end_marked {
            tokio::select! {
                room = self.to_transport.clone().reserve_owned(), if !marked => {
                    let Ok(room) = room else {
                        return None;
                    };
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
                    let Some(frame) = frame else {
                        return None;
                    };
                    self.take(frame);
                }
            }
        }
        self.other_end_marked = false;

        Some(BridgeState {
            outgoing,
            incoming: self.incoming.checkpoint(),
        })
    }

    /// Takes one frame from the other end: its message onto `incoming`, or its
    /// mark.
    fn take(&mut self, frame: Frame<T>) {
        match frame {
            Frame::Message(message) => self.incoming.send(message),
            Frame::Checkpoint => self.other_end_marked = true,
        }
    }
}

/// What a bridge sends the other end's bridge. A transport carries it without
/// looking inside.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Frame<T> {
    Message(T),
    Checkpoint,
}

/// What a bridge saves at a checkpoint. Whoever keeps it doesn't look inside.
#[derive(Serialize, Deserialize)]
pub(super) struct BridgeState<T> {
    outgoing: CheckpointState<T>,
    incoming: CheckpointState<T>,
}

#[cfg(test)]
mod tests {
    use tokio::sync::mpsc;

    use super::Bridge;

    #[tokio::test]
    async fn a_message_that_had_not_crossed_at_a_checkpoint_is_kept_by_the_end_that_sent_it() {
        let (mut near_sender, near_outgoing) = checkpoint_queue::channel::<u32>();
        let (near_incoming, _near_receiver) = checkpoint_queue::channel::<u32>();
        let (mut far_sender, far_outgoing) = checkpoint_queue::channel::<u32>();
        let (far_incoming, mut far_receiver) = checkpoint_queue::channel::<u32>();
        let (near_to_far, far_from_near) = mpsc::channel(1);
        let (far_to_near, near_from_far) = mpsc::channel(1);
        let mut near = Bridge::new(near_outgoing, near_to_far, near_from_far, near_incoming);
        let mut far = Bridge::new(far_outgoing, far_to_near, far_from_near, far_incoming);

        near_sender.send(1);
        let crossed = tokio::select! {
            () = near.run() => panic!("Neither side of the near bridge is over"),
            () = far.run() => panic!("Neither side of the far bridge is over"),
            sent = far_receiver.receive() => sent,
        };

        near_sender.send(2);
        let near_sender_checkpoint = near_sender.checkpoint();
        far_sender.checkpoint();
        let (near_state, _far_state) = tokio::join!(near.checkpoint(), far.checkpoint());
        let (_sender, mut kept) =
            checkpoint_queue::open(near_sender_checkpoint, near_state.unwrap().outgoing);

        assert_eq!(crossed, Some(1));
        assert_eq!(kept.receive().await, Some(2));
    }

    #[tokio::test]
    async fn bridges_opened_from_a_checkpoint_give_the_message_the_checkpointed_bridges_give_next()
    {
        let (mut near_sender, near_outgoing) = checkpoint_queue::channel::<u32>();
        let (near_incoming, mut near_receiver) = checkpoint_queue::channel::<u32>();
        let (mut far_sender, far_outgoing) = checkpoint_queue::channel::<u32>();
        let (far_incoming, mut far_receiver) = checkpoint_queue::channel::<u32>();
        let (near_to_far, far_from_near) = mpsc::channel(1);
        let (far_to_near, near_from_far) = mpsc::channel(1);
        let mut near = Bridge::new(near_outgoing, near_to_far, near_from_far, near_incoming);
        let mut far = Bridge::new(far_outgoing, far_to_near, far_from_near, far_incoming);

        // Make some requests: two messages are sent, and the first is received.
        near_sender.send(1);
        near_sender.send(2);
        let first = tokio::select! {
            () = near.run() => panic!("Neither side of the near bridge is over"),
            () = far.run() => panic!("Neither side of the far bridge is over"),
            sent = far_receiver.receive() => sent,
        };

        // Checkpoint: each sender, then the bridges, then each receiver.
        let near_sender_state = near_sender.checkpoint();
        let far_sender_state = far_sender.checkpoint();
        let (near_state, far_state) = tokio::join!(near.checkpoint(), far.checkpoint());
        let (near_state, far_state) = (near_state.unwrap(), far_state.unwrap());
        let near_receiver_state = near_receiver.checkpoint();
        let far_receiver_state = far_receiver.checkpoint();

        // Finish the requests: the second message is received.
        let second = tokio::select! {
            () = near.run() => panic!("Neither side of the near bridge is over"),
            () = far.run() => panic!("Neither side of the far bridge is over"),
            sent = far_receiver.receive() => sent,
        };

        // Restore: both bridges are opened from the checkpoint, over a new transport.
        let (near_to_far, far_from_near) = mpsc::channel(1);
        let (far_to_near, near_from_far) = mpsc::channel(1);
        let (_near_sender, _near_receiver, mut near) = Bridge::open(
            near_state,
            near_sender_state,
            near_receiver_state,
            near_to_far,
            near_from_far,
        );
        let (_far_sender, mut far_receiver, mut far) = Bridge::open(
            far_state,
            far_sender_state,
            far_receiver_state,
            far_to_near,
            far_from_near,
        );

        // Finish the requests: the second message is received again.
        let second_again = tokio::select! {
            () = near.run() => panic!("Neither side of the near bridge is over"),
            () = far.run() => panic!("Neither side of the far bridge is over"),
            sent = far_receiver.receive() => sent,
        };

        assert_eq!(first, Some(1));
        assert_eq!(second, Some(2));
        assert_eq!(second_again, second);
    }

    #[tokio::test]
    #[ignore]
    async fn a_message_in_the_transport_at_a_checkpoint_comes_once_to_the_restored_other_end() {
        let (mut near_sender, near_outgoing) = checkpoint_queue::channel::<u32>();
        let (near_incoming, mut near_receiver) = checkpoint_queue::channel::<u32>();
        let (mut far_sender, far_outgoing) = checkpoint_queue::channel::<u32>();
        let (far_incoming, mut far_receiver) = checkpoint_queue::channel::<u32>();
        // The test is the link from near to far, so a frame crosses only when the test
        // forwards it.
        let (near_to_link, mut link_from_near) = mpsc::channel(1);
        let (link_to_far, far_from_link) = mpsc::channel(1);
        let (far_to_near, near_from_far) = mpsc::channel(1);
        let mut near = Bridge::new(near_outgoing, near_to_link, near_from_far, near_incoming);
        let mut far = Bridge::new(far_outgoing, far_to_near, far_from_link, far_incoming);

        // The first message crosses, since the link forwards it.
        near_sender.send(1);
        let first = tokio::select! {
            () = near.run() => panic!("Neither side of the near bridge is over"),
            frame = link_from_near.recv() => frame.unwrap(),
        };
        link_to_far.send(first).await.unwrap();
        let crossed = tokio::select! {
            () = far.run() => panic!("Neither side of the far bridge is over"),
            sent = far_receiver.receive() => sent,
        };

        // The second message is in the link, which takes it from the near end and
        // doesn't forward it.
        near_sender.send(2);
        let in_the_link = tokio::select! {
            () = near.run() => panic!("Neither side of the near bridge is over"),
            frame = link_from_near.recv() => frame.unwrap(),
        };

        // Checkpoint: the link forwards what it holds and the near end's mark while the
        // bridges wait.
        let near_sender_state = near_sender.checkpoint();
        let far_sender_state = far_sender.checkpoint();
        let forward = async {
            link_to_far.send(in_the_link).await.unwrap();
            let mark = link_from_near.recv().await.unwrap();
            link_to_far.send(mark).await.unwrap();
        };
        let (near_state, far_state, ()) =
            tokio::join!(near.checkpoint(), far.checkpoint(), forward);
        let (near_state, far_state) = (near_state.unwrap(), far_state.unwrap());
        let near_receiver_state = near_receiver.checkpoint();
        let far_receiver_state = far_receiver.checkpoint();

        // Restore: both bridges are opened from the checkpoint, and a third message is
        // sent.
        let (near_to_far, far_from_near) = mpsc::channel(1);
        let (far_to_near, near_from_far) = mpsc::channel(1);
        let (mut near_sender, _near_receiver, mut near) = Bridge::open(
            near_state,
            near_sender_state,
            near_receiver_state,
            near_to_far,
            near_from_far,
        );
        let (_far_sender, mut far_receiver, mut far) = Bridge::open(
            far_state,
            far_sender_state,
            far_receiver_state,
            far_to_near,
            far_from_near,
        );
        near_sender.send(3);
        let both_received = async { [far_receiver.receive().await, far_receiver.receive().await] };
        let after_the_restore = tokio::select! {
            () = near.run() => panic!("Neither side of the near bridge is over"),
            () = far.run() => panic!("Neither side of the far bridge is over"),
            received = both_received => received,
        };

        assert_eq!(crossed, Some(1));
        assert_eq!(after_the_restore, [Some(2), Some(3)]);
    }
}
