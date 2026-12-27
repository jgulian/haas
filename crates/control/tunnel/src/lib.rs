#[cfg(test)]
mod tests;

mod bridge;
mod database;
mod link;
pub mod manager;
mod splitter;

use std::future::pending;

use futures_util::future::BoxFuture;
use rmpv::Value;
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot};

use bridge::{Bridge, BridgeState, Frame};
use checkpoint_queue::{CheckpointState, CheckpointedReceiver, CheckpointedSender};
use link::{Link, ProtocolViolation};
use manager::{TunnelBytes, TunnelStream};

pub use database::{StreamFull, create_tables};

/// The tunnel closed before a checkpoint could finish.
#[derive(Debug, PartialEq, Eq)]
pub struct TunnelClosed;

/// One end of a tunnel to another worker, which carries msgpack values each
/// way. The other end receives each message this end sends once and in order,
/// even when the workers connect again, which rests on `Link` doing that for
/// packets.
///
/// Dropping `to_other_end` closes the tunnel. Once the other end has closed it,
/// `from_other_end` is over after the messages that had already come.
///
/// Note: its layers are `split` and `join` over a `Link`, whose streams are the
/// QUIC streams the `TunnelManager` has for the tunnel.
pub struct Tunnel {
    pub to_other_end: CheckpointedSender<Value>,
    pub from_other_end: CheckpointedReceiver<Value>,
    checkpoint_requests: mpsc::Sender<oneshot::Sender<BridgeState<Value>>>,
}

impl Tunnel {
    fn new(streams: mpsc::Receiver<TunnelStream>) -> Tunnel {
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

    fn restore(state: TunnelState, streams: mpsc::Receiver<TunnelStream>) -> Tunnel {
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

    pub async fn checkpoint(&mut self) -> Result<TunnelState, TunnelClosed> {
        let to_other_end = self.to_other_end.checkpoint();
        let (saved, bridge) = oneshot::channel();
        self.checkpoint_requests
            .send(saved)
            .await
            .map_err(|_| TunnelClosed)?;
        let bridge = bridge.await.map_err(|_| TunnelClosed)?;
        let from_other_end = self.from_other_end.checkpoint();

        Ok(TunnelState {
            to_other_end,
            bridge,
            from_other_end,
        })
    }
}

#[derive(Serialize, Deserialize)]
pub struct TunnelState {
    to_other_end: CheckpointState<Value>,
    bridge: BridgeState<Value>,
    from_other_end: CheckpointState<Value>,
}

fn spawn_layers(
    streams: mpsc::Receiver<TunnelStream>,
) -> (mpsc::Sender<Frame<Value>>, mpsc::Receiver<Frame<Value>>) {
    let (to_other_end, from_sender) = mpsc::channel(1);
    let (to_link, from_splitter) = mpsc::channel(1);
    let (to_joiner, from_link) = mpsc::channel(1);
    let (to_receiver, from_other_end) = mpsc::channel(1);
    let (given, mut link_streams) = mpsc::channel(1);
    let receiver = to_receiver.clone();

    tokio::spawn(async move {
        let joined = async move {
            let joined = splitter::join(from_link, to_receiver).await;
            joined.unwrap_or_else(|ProtocolViolation(broken)| {
                panic!("A tunnel's other end is a worker, which splits its messages: {broken}")
            });
        };
        let linked = async move {
            let mut link = Link::new(from_splitter, to_joiner);
            let linked = link.run(&mut link_streams).await;
            linked.unwrap_or_else(|ProtocolViolation(broken)| {
                panic!(
                    "A tunnel's other end is a worker, which keeps the link's protocol: {broken}"
                )
            });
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

/// Gives a tunnel's link each stream the manager has for the tunnel, until the
/// other end closes the tunnel, the manager has no more or the link is over.
/// After that the link has no stream to come, which ends it once its last
/// stream does.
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
