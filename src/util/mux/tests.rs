use tokio::sync::mpsc;

use super::{Demux, Mux};

#[tokio::test]
async fn a_message_muxed_on_one_lane_comes_out_of_the_demux_on_the_same_lane() {
    let (to_channel, from_channel) = mpsc::channel(1);
    let (to_first, first_to_mux) = mpsc::channel(1);
    let (to_second, second_to_mux) = mpsc::channel(1);
    let (first_from_demux, mut from_first) = mpsc::channel(1);
    let (second_from_demux, mut from_second) = mpsc::channel(1);
    let mut mux = Mux::new(to_channel);
    let mut demux = Demux::new(from_channel);
    mux.add("first", first_to_mux);
    mux.add("second", second_to_mux);
    demux.add("first", first_from_demux);
    demux.add("second", second_from_demux);

    to_second.try_send(2).expect("The lane has room");
    to_first.try_send(1).expect("The lane has room");
    let received = tokio::select! {
        () = mux.run() => panic!("Neither the channel nor the lanes are over"),
        () = demux.run() => panic!("Neither the channel nor the lanes are over"),
        received = async { (from_first.recv().await, from_second.recv().await) } => received,
    };

    assert_eq!(received, (Some(1), Some(2)));
}
