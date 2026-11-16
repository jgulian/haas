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
    let (_sender, mut kept) = checkpoint_queue::open(near_sender_checkpoint, near_state.outgoing);

    assert_eq!(crossed, Some(1));
    assert_eq!(kept.receive().await, Some(2));
}

#[tokio::test]
async fn bridges_opened_from_a_checkpoint_give_the_message_the_checkpointed_bridges_give_next() {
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
    // The test is the link from near to far, so a frame crosses only when the test forwards it.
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

    // The second message is in the link, which takes it from the near end and doesn't forward it.
    near_sender.send(2);
    let in_the_link = tokio::select! {
        () = near.run() => panic!("Neither side of the near bridge is over"),
        frame = link_from_near.recv() => frame.unwrap(),
    };

    // Checkpoint: the link forwards what it holds and the near end's mark while the bridges wait.
    let near_sender_state = near_sender.checkpoint();
    let far_sender_state = far_sender.checkpoint();
    let forward = async {
        link_to_far.send(in_the_link).await.unwrap();
        let mark = link_from_near.recv().await.unwrap();
        link_to_far.send(mark).await.unwrap();
    };
    let (near_state, far_state, ()) = tokio::join!(near.checkpoint(), far.checkpoint(), forward);
    let near_receiver_state = near_receiver.checkpoint();
    let far_receiver_state = far_receiver.checkpoint();

    // Restore: both bridges are opened from the checkpoint, and a third message is sent.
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
