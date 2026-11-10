use tokio::sync::mpsc;

use super::Bridge;
use crate::util::checkpoint_queue::{self, Sent};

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
    let (_sender, mut kept) = checkpoint_queue::open(near_sender_checkpoint, near_state.outgoing);

    assert_eq!(crossed, Some(Sent::Message(1)));
    assert_eq!(kept.receive().await, Some(Sent::Message(2)));
}
