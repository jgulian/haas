use tokio::sync::mpsc;

use super::{MAX_PACKET, join, split};

#[tokio::test]
async fn a_message_bigger_than_a_packet_is_joined_whole() {
    let (to_splitter, messages) = mpsc::channel(1);
    let (to_joiner, packets) = mpsc::channel(1);
    let (to_receiver, mut joined) = mpsc::channel(1);
    let message = "m".repeat(3 * MAX_PACKET);

    to_splitter.send(message.clone()).await.unwrap();
    let joined = tokio::select! {
        () = split(messages, to_joiner) => panic!("Neither side of the splitter is over"),
        ended = join::<String>(packets, to_receiver) => panic!("The joiner ended: {ended:?}"),
        joined = joined.recv() => joined,
    };

    assert_eq!(joined, Some(message));
}
