//! Many lanes of messages over one channel. A `Mux` puts each lane's messages on the channel, and
//! a `Demux` at the other end of the channel gives each message to the lane it came from.

#[cfg(test)]
mod tests;

use std::collections::HashMap;

use futures_util::{
    StreamExt,
    stream::{self, BoxStream, SelectAll},
};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

/// The end of the channel that the lanes' messages go into.
pub(crate) struct Mux<M> {
    /// The messages of every lane, each already with its lane's name.
    lanes: SelectAll<BoxStream<'static, Muxed<M>>>,
    to_channel: mpsc::Sender<Muxed<M>>,
}

impl<M: Send + 'static> Mux<M> {
    pub(crate) fn new(to_channel: mpsc::Sender<Muxed<M>>) -> Mux<M> {
        Mux {
            lanes: SelectAll::new(),
            to_channel,
        }
    }

    /// Adds the lane `lane`, whose messages come from `from_lane`. The `Demux` has a lane of the
    /// same name.
    pub(crate) fn add(&mut self, lane: &str, mut from_lane: mpsc::Receiver<M>) {
        let lane = lane.to_owned();
        let messages =
            stream::poll_fn(move |context| from_lane.poll_recv(context)).map(move |message| {
                Muxed {
                    lane: lane.clone(),
                    message,
                }
            });

        self.lanes.push(messages.boxed());
    }

    /// Moves the lanes' messages onto the channel, a lane's messages in the order it gave them,
    /// until the channel is over or every lane is. Dropping it loses nothing.
    pub(crate) async fn run(&mut self) {
        loop {
            let Ok(room) = self.to_channel.reserve().await else {
                return;
            };
            let Some(muxed) = self.lanes.next().await else {
                return;
            };

            room.send(muxed);
        }
    }
}

/// The end of the channel that the lanes' messages come out of.
pub(crate) struct Demux<M> {
    from_channel: mpsc::Receiver<Muxed<M>>,
    lanes: HashMap<String, mpsc::Sender<M>>,
    /// A message taken from the channel that its lane hasn't had room for yet.
    waiting: Option<Muxed<M>>,
}

impl<M> Demux<M> {
    pub(crate) fn new(from_channel: mpsc::Receiver<Muxed<M>>) -> Demux<M> {
        Demux {
            from_channel,
            lanes: HashMap::new(),
            waiting: None,
        }
    }

    /// Adds the lane `lane`, whose messages go to `to_lane`. It's added before the `Mux` sends
    /// anything on the lane of the same name.
    pub(crate) fn add(&mut self, lane: &str, to_lane: mpsc::Sender<M>) {
        let replaced = self.lanes.insert(lane.to_owned(), to_lane);

        assert!(replaced.is_none(), "A lane is added once");
    }

    /// Moves each message from the channel to its lane, until the channel is over or the lane of
    /// a message is. Dropping it loses nothing.
    ///
    /// Note: It waits for a message's lane to have room before it takes the next message, so a
    /// lane nothing takes from holds up every other lane.
    pub(crate) async fn run(&mut self) {
        loop {
            if self.waiting.is_none() {
                let Some(muxed) = self.from_channel.recv().await else {
                    return;
                };
                self.waiting = Some(muxed);
            }

            let lane = &self.waiting.as_ref().expect("A message is waiting").lane;
            let to_lane = self.lanes.get(lane).expect("A message's lane was added");
            let Ok(room) = to_lane.reserve().await else {
                return;
            };
            let muxed = self.waiting.take().expect("A message is waiting");

            room.send(muxed.message);
        }
    }
}

/// A lane's message as it crosses the channel, with the name of its lane.
#[derive(Serialize, Deserialize)]
pub(crate) struct Muxed<M> {
    lane: String,
    message: M,
}
