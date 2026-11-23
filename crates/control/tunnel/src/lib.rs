#[cfg(test)]
mod tests;

mod bridge;
mod database;
pub mod manager;

use std::future::pending;

use futures_util::future::BoxFuture;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot};

use bridge::{Bridge, BridgeState, Frame};
use checkpoint_queue::{CheckpointState, CheckpointedReceiver, CheckpointedSender};
use link::link::Link;
use link::splitter;
use manager::{TunnelBytes, TunnelStream};

pub use database::{StreamFull, create_tables};

/// What a tunnel can carry: anything both ends can write as msgpack and read back.
pub trait TunnelMessage: Serialize + DeserializeOwned + Clone + Send + 'static {}

impl<M: Serialize + DeserializeOwned + Clone + Send + 'static> TunnelMessage for M {}

/// One end of a tunnel to another worker, which carries `M`s each way. The other end receives
/// each message this end sends once and in order, even when the workers connect again, which
/// rests on `Link` doing that for packets.
///
/// Dropping `to_other_end` closes the tunnel. Once the other end has closed it, `from_other_end`
/// is over after the messages that had already come.
///
/// Note: its layers are `split` and `join` over a `Link`, whose streams are the QUIC streams the
/// `TunnelManager` has for the tunnel.
pub struct Tunnel<M> {
    pub to_other_end: CheckpointedSender<M>,
    pub from_other_end: CheckpointedReceiver<M>,
    checkpoint_requests: mpsc::Sender<oneshot::Sender<BridgeState<M>>>,
}

impl<M: TunnelMessage> Tunnel<M> {
    fn new(streams: mpsc::Receiver<TunnelStream>) -> Tunnel<M> {
        let (to_other_end, outgoing) = checkpoint_queue::channel();
        let (incoming, from_other_end) = checkpoint_queue::channel();
        let (to_layers, from_layers) = spawn_layers(streams);
        let bridge = Bridge::new(outgoing, to_layers, from_layers, incoming);

        Tunnel {
            to_other_end,
            from_other_end,
            checkpoint_requests: bridge.spawn(),
        }
    }

    fn restore(state: TunnelState<M>, streams: mpsc::Receiver<TunnelStream>) -> Tunnel<M> {
        let (to_layers, from_layers) = spawn_layers(streams);
        let (to_other_end, from_other_end, bridge) = Bridge::open(
            state.bridge,
            state.to_other_end,
            state.from_other_end,
            to_layers,
            from_layers,
        );

        Tunnel {
            to_other_end,
            from_other_end,
            checkpoint_requests: bridge.spawn(),
        }
    }

    pub async fn checkpoint(&mut self) -> TunnelState<M> {
        let to_other_end = self.to_other_end.checkpoint();
        let (saved, bridge) = oneshot::channel();
        let requested = self.checkpoint_requests.send(saved).await;
        requested.expect("A tunnel is open through a checkpoint");
        let bridge = bridge.await.expect("A tunnel is open through a checkpoint");
        let from_other_end = self.from_other_end.checkpoint();

        TunnelState {
            to_other_end,
            bridge,
            from_other_end,
        }
    }

    // we will also have a ... some sort of channel -> tunnel forwarding and vice versa
}

#[derive(Serialize, Deserialize)]
pub struct TunnelState<M> {
    to_other_end: CheckpointState<M>,
    bridge: BridgeState<M>,
    from_other_end: CheckpointState<M>,
}

fn spawn_layers<M: TunnelMessage>(
    streams: mpsc::Receiver<TunnelStream>,
) -> (mpsc::Sender<Frame<M>>, mpsc::Receiver<Frame<M>>) {
    let (to_other_end, from_sender) = mpsc::channel(1);
    let (to_link, from_splitter) = mpsc::channel(1);
    let (to_joiner, from_link) = mpsc::channel(1);
    let (to_receiver, from_other_end) = mpsc::channel(1);
    let (given, mut link_streams) = mpsc::channel(1);
    let mut link = Link::new(None, from_splitter, to_joiner);
    let receiver = to_receiver.clone();

    tokio::spawn(async move {
        let joined = async {
            let joined = splitter::join(from_link, to_receiver).await;
            joined.expect("A tunnel's other end is a worker, which splits its messages");
        };
        let linked = async {
            let linked = link.run(&mut link_streams).await;
            linked.expect("A tunnel's other end is a worker, which keeps the link's protocol");
        };
        let layers = async {
            tokio::join!(
                splitter::split(from_sender, to_link),
                joined,
                linked,
                give_streams(streams, given),
            );
        };

        tokio::select! {
            () = layers => {}
            () = receiver.closed() => {}
        }
    });

    (to_other_end, from_other_end)
}

/// Gives a tunnel's link each stream the manager has for the tunnel, until the other end closes
/// the tunnel, the manager has no more or the link is over. After that the link has no stream to
/// come, which ends it once its last stream does.
async fn give_streams(
    mut from_manager: mpsc::Receiver<TunnelStream>,
    to_link: mpsc::Sender<TunnelBytes>,
) {
    let mut closed: BoxFuture<'static, ()> = Box::pin(pending());

    loop {
        tokio::select! {
            stream = from_manager.recv() => {
                let Some(stream) = stream else {
                    return;
                };
                closed = stream.dropped_by_other_end;
                if to_link.send(stream.bytes).await.is_err() {
                    return;
                }
            }
            () = &mut closed => return,
            () = to_link.closed() => return,
        }
    }
}
