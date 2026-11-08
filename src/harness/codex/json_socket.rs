use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use tokio_tungstenite::{WebSocketStream, accept_async, client_async, tungstenite::Message};

use crate::domain::{GuestFault, NetworkRelay, RelayStream};

pub(super) struct JsonSocket {
    socket: WebSocketStream<RelayStream>,
    name: &'static str,
}

impl JsonSocket {
    pub(super) async fn connect(
        relay: &NetworkRelay,
        port: u16,
        name: &'static str,
    ) -> Result<JsonSocket, GuestFault> {
        let url = format!("ws://127.0.0.1:{port}");
        let (socket, _) = client_async(url, relay.connect(port))
            .await
            .map_err(|error| {
                GuestFault(format!("{name}: The WebSocket handshake failed: {error}"))
            })?;

        Ok(JsonSocket { socket, name })
    }

    pub(super) async fn accept(
        stream: RelayStream,
        name: &'static str,
    ) -> Result<JsonSocket, GuestFault> {
        let socket = accept_async(stream).await.map_err(|error| {
            GuestFault(format!("{name}: The WebSocket handshake failed: {error}"))
        })?;

        Ok(JsonSocket { socket, name })
    }

    pub(super) async fn send(&mut self, message: Value) -> Result<(), GuestFault> {
        self.socket
            .send(Message::text(message.to_string()))
            .await
            .map_err(|error| {
                GuestFault(format!(
                    "{}: A message couldn't be sent: {error}",
                    self.name
                ))
            })
    }

    pub(super) async fn receive(&mut self) -> Result<Value, GuestFault> {
        loop {
            let message = self
                .socket
                .next()
                .await
                .ok_or_else(|| GuestFault(format!("{}: The connection closed", self.name)))?
                .map_err(|error| {
                    GuestFault(format!("{}: The connection broke: {error}", self.name))
                })?;
            match message {
                Message::Text(text) => {
                    return serde_json::from_str(&text).map_err(|error| {
                        GuestFault(format!("{}: A message that isn't JSON: {error}", self.name))
                    });
                }
                Message::Ping(_) | Message::Pong(_) => {}
                other => {
                    return Err(GuestFault(format!(
                        "{}: A message that isn't text: {other:?}",
                        self.name
                    )));
                }
            }
        }
    }
}
