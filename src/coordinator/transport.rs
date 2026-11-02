//! Streams: bidirectional connections between participants on any hosts, addressed by name, not by
//! participant or host. At most two participants have a stream open at one time. It orders messages
//! by sequence number, sends them again after a reconnect, and refuses a sender whose lease is
//! stale. It keeps each message until it's acked, and knows nothing else of checkpoints.
//!
//! Note: Safe without the database because every failure rolls back both ends together, so only the
//! messages in transit at a checkpoint need keeping.

use serde_json::Value;
use tokio::sync::mpsc::{Receiver, Sender};

#[derive(Debug, PartialEq)]
pub(crate) struct StreamFull;

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Message {
    pub(crate) capability: String,
    pub(crate) body: Value,
}

pub(crate) struct Stream {
    incoming: Receiver<Message>,
    outgoing: Sender<Message>,
}

impl Stream {
    pub(crate) async fn send(&mut self, message: Message) {
        self.outgoing
            .send(message)
            .await
            .expect("An open stream never stops");
    }

    pub(crate) async fn next(&mut self) -> Message {
        self.incoming
            .recv()
            .await
            .expect("An open stream never stops")
    }
}
