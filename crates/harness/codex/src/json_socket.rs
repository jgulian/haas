use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use tokio_tungstenite::tungstenite::protocol::Role;
use tokio_tungstenite::{WebSocketStream, accept_async, client_async, tungstenite::Message};

use domain::Fault;
use network_relay::{NetworkRelay, RelayStream};

pub(super) struct JsonSocket {
    socket: WebSocketStream<RelayStream>,
}

impl JsonSocket {
    pub(super) async fn connect(relay: &NetworkRelay, port: u16) -> Result<JsonSocket, Fault> {
        let url = format!("ws://127.0.0.1:{port}");
        let (socket, _) = client_async(url, relay.connect(port))
            .await
            .map_err(|_| Fault::Guest("WebSocket: The handshake failed"))?;

        Ok(JsonSocket { socket })
    }

    pub(super) async fn accept(stream: RelayStream) -> Result<JsonSocket, Fault> {
        let socket = accept_async(stream)
            .await
            .map_err(|_| Fault::Guest("WebSocket: The handshake failed"))?;

        Ok(JsonSocket { socket })
    }

    pub(super) async fn resume(stream: RelayStream) -> JsonSocket {
        let socket = WebSocketStream::from_raw_socket(stream, Role::Server, None).await;

        JsonSocket { socket }
    }

    pub(super) fn connection(&self) -> u64 {
        self.socket.get_ref().connection()
    }

    pub(super) async fn send(&mut self, message: Value) -> Result<(), Fault> {
        self.socket
            .send(Message::text(message.to_string()))
            .await
            .map_err(|_| Fault::Guest("WebSocket: A message couldn't be sent"))
    }

    pub(super) async fn receive(&mut self) -> Result<Value, Fault> {
        loop {
            let message = self
                .socket
                .next()
                .await
                .ok_or(Fault::Guest("WebSocket: The connection closed"))?
                .map_err(|_| Fault::Guest("WebSocket: The connection broke"))?;
            match message {
                Message::Text(text) => {
                    return serde_json::from_str(&text)
                        .map_err(|_| Fault::Guest("WebSocket: A message that isn't JSON"));
                }
                Message::Ping(_) | Message::Pong(_) => {}
                _ => {
                    return Err(Fault::Guest("WebSocket: A message that isn't text"));
                }
            }
        }
    }
}
