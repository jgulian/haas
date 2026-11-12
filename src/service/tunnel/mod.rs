#[cfg(test)]
pub(crate) mod tests;

pub(crate) mod manager;

use std::future::pending;

use futures_util::future::BoxFuture;
use serde::{Serialize, de::DeserializeOwned};
use tokio::sync::mpsc;

use crate::util::{
    link::Link,
    splitter::{join, split},
};
use manager::{TunnelBytes, TunnelStream};

/// What a tunnel can carry: anything both ends can write as msgpack and read back.
pub(crate) trait TunnelMessage: Serialize + DeserializeOwned + Send + 'static {}

impl<M: Serialize + DeserializeOwned + Send + 'static> TunnelMessage for M {}

/// One end of a tunnel to another worker, which carries `M`s each way. The other end receives
/// each message this end sends once and in order, even when the workers connect again, which
/// rests on `Link` doing that for packets.
///
/// Dropping `from_other_end` closes the tunnel. Once the other end has closed it, sending fails,
/// and `from_other_end` is over after the messages that had already come.
///
/// Note: its layers are `split` and `join` over a `Link`, whose streams are the QUIC streams the
/// `TunnelManager` has for the tunnel.
pub(crate) struct Tunnel<M> {
    pub(crate) to_other_end: mpsc::Sender<M>,
    pub(crate) from_other_end: mpsc::Receiver<M>,
}

impl<M: TunnelMessage> Tunnel<M> {
    fn new(streams: mpsc::Receiver<TunnelStream>) -> Tunnel<M> {
        let (to_other_end, from_sender) = mpsc::channel(1);
        let (to_link, from_splitter) = mpsc::channel(1);
        let (to_joiner, from_link) = mpsc::channel(1);
        let (to_receiver, from_other_end) = mpsc::channel(1);
        let (given, link_streams) = mpsc::channel(1);
        let link = Link::new(from_splitter, to_joiner);
        let receiver = to_receiver.clone();

        tokio::spawn(async move {
            let joined = async {
                let joined = join(from_link, to_receiver).await;
                joined.expect("A tunnel's other end is a worker, which splits its messages");
            };
            let linked = async {
                let linked = link.run(link_streams).await;
                linked.expect("A tunnel's other end is a worker, which keeps the link's protocol");
            };
            let layers = async {
                tokio::join!(
                    split(from_sender, to_link),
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

        Tunnel {
            to_other_end,
            from_other_end,
        }
    }

    // we will also have a ... some sort of channel -> tunnel forwarding and vice versa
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
