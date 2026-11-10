use super::{ReceiverCheckpoint, SenderCheckpoint, Sent, channel, open};

#[tokio::test]
async fn four_messages_sent_are_received_in_order() {
    let (mut sender, mut receiver) = channel::<u32>();

    for message in 1..=4 {
        sender.send(message);
    }
    let mut received = Vec::new();
    for _ in 0..4 {
        received.push(receiver.receive().await);
    }

    assert_eq!(
        received,
        [1, 2, 3, 4].map(|message| Some(Sent::Message(message)))
    );
}

#[tokio::test]
async fn a_channel_opened_from_its_checkpoints_gives_what_was_left_and_then_what_comes_next() {
    let (mut sender, mut receiver) = channel::<u32>();

    for message in 1..=4 {
        sender.send(message);
    }
    let received = [receiver.receive().await, receiver.receive().await];

    let sender_checkpoint = serde_json::to_value(sender.checkpoint()).unwrap();
    let receiver_checkpoint = serde_json::to_value(receiver.checkpoint().await).unwrap();
    drop((sender, receiver));

    let sender_checkpoint: SenderCheckpoint = serde_json::from_value(sender_checkpoint).unwrap();
    let receiver_checkpoint: ReceiverCheckpoint<u32> =
        serde_json::from_value(receiver_checkpoint).unwrap();

    let (mut sender, mut receiver) = open(sender_checkpoint, receiver_checkpoint);
    sender.send(5);
    sender.send(6);
    let mut received_after = Vec::new();
    for _ in 0..4 {
        received_after.push(receiver.receive().await);
    }

    assert_eq!(received, [1, 2].map(|message| Some(Sent::Message(message))));
    assert_eq!(
        received_after,
        [3, 4, 5, 6].map(|message| Some(Sent::Message(message)))
    );
}
