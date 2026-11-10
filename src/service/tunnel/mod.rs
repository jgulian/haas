#[cfg(test)]
pub(crate) mod tests;

mod link;
pub(crate) mod manager;

use bytes::Bytes;
use serde::{Serialize, de::DeserializeOwned};
use tokio::sync::{
    Mutex,
    mpsc::{self, Receiver, Sender, UnboundedReceiver},
    oneshot,
};

use link::{Link, Outgoing};
use manager::TunnelStreams;

pub(super) enum TunnelTarget {
    Client,
    Api,
    Harness,
    Workspace,
}

pub(crate) struct Tunnel {
    outgoing: Sender<Outgoing>,
    messages: Mutex<UnboundedReceiver<Bytes>>,
    requests: Mutex<UnboundedReceiver<(u64, Bytes)>>,
}

impl Tunnel {
    fn new(connections: Receiver<TunnelStreams>) -> Tunnel {
        let (outgoing, outgoing_receiver) = mpsc::channel(1);
        let (message_sender, messages) = mpsc::unbounded_channel();
        let (request_sender, requests) = mpsc::unbounded_channel();
        tokio::spawn(Link::new(message_sender, request_sender).run(connections, outgoing_receiver));

        Tunnel {
            outgoing,
            messages: Mutex::new(messages),
            requests: Mutex::new(requests),
        }
    }

    pub(crate) async fn send<T: Serialize>(&self, message: T) {
        self.outgoing
            .send(Outgoing::Message(encode(&message)))
            .await
            .expect("The tunnel's other end stays open");
    }

    pub(super) async fn receive<T: DeserializeOwned>(&self) -> T {
        let body = self.messages.lock().await.recv().await;

        decode(&body.expect("The tunnel's other end stays open"))
    }

    // most communication will be messages speced out in area.
    pub(super) async fn remote<T: Serialize, R: DeserializeOwned>(&self, request: T) -> R {
        let (reply, response) = oneshot::channel();
        self.outgoing
            .send(Outgoing::Request {
                body: encode(&request),
                reply,
            })
            .await
            .expect("The tunnel's other end stays open");
        let body = response.await.expect("The tunnel's other end stays open");

        decode(&body)
    }

    pub(super) async fn answer<T: DeserializeOwned, R: Serialize>(
        &self,
        answer: impl FnOnce(T) -> R,
    ) {
        let request = self.requests.lock().await.recv().await;
        let (id, body) = request.expect("The tunnel's other end stays open");
        let response = answer(decode(&body));

        self.outgoing
            .send(Outgoing::Response {
                id,
                body: encode(&response),
            })
            .await
            .expect("The tunnel's other end stays open");
    }

    // we will also have a ... some sort of channel -> tunnel forwarding and vice versa
}

fn encode(value: &impl Serialize) -> Bytes {
    Bytes::from(rmp_serde::to_vec_named(value).expect("A tunnel message serializes"))
}

fn decode<T: DeserializeOwned>(body: &[u8]) -> T {
    rmp_serde::from_slice(body).expect("The other end sends this tunnel's message type")
}
