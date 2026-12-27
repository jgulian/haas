use std::future::poll_fn;
use std::sync::Mutex;

use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::header::AUTHORIZATION;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;

use domain::Fault;
use machine::{CapabilityAddress, Control, MessageTarget};
use network_relay::NetworkRelay;

/// TCP port `codex-app-server` listens on in its guest.
pub(super) const PORT: u16 = 4500;

/// The most bytes of a message from the app server.
const MOST_MESSAGE_BYTES: usize = 64 * 1024 * 1024;

/// The host's websocket connection to the app server in the guest, while there
/// is one. The capability is woken for each message the app server sends, and
/// takes it in a hook, so a save, which comes between hooks, never sees one
/// halfway through. The connection isn't saved.
#[derive(Default)]
pub(super) struct Connection(Mutex<Option<OpenConnection>>);

/// A connection from when it's opened, which is before the guest accepts it.
struct OpenConnection {
    to_app_server: UnboundedSender<Value>,
    /// What the app server sent and no hook took yet, and last the fault the
    /// connection ended with.
    from_app_server: UnboundedReceiver<Result<Value, Fault>>,
    /// The task that connects, and carries the messages both ways ([`carry`]).
    task: JoinHandle<()>,
}

impl Drop for OpenConnection {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Connection {
    /// Connects to the app server, which takes `token`, without waiting for it:
    /// what's sent before then goes once it's connected. For each message from
    /// the app server, and once if the connection ends, `capability` is sent a
    /// nil capability message, which it takes the message for
    /// ([`Self::take_received`]).
    pub(super) fn open(&self, control: Control, capability: CapabilityAddress, token: String) {
        let (to_app_server, outgoing) = mpsc::unbounded_channel();
        let (incoming, from_app_server) = mpsc::unbounded_channel();
        let task = tokio::spawn(async move {
            let receive = |received| {
                let _ = incoming.send(received);
                let target = MessageTarget::Capability(capability.clone());
                control.send_message(target, rmpv::Value::Nil);
            };

            let ended = carry(&control, &token, outgoing, &receive).await;
            receive(Err(ended));
        });

        *self.0.lock().unwrap() = Some(OpenConnection {
            to_app_server,
            from_app_server,
            task,
        });
    }

    /// Drops the connection, if there is one, and what no hook took from it.
    pub(super) fn close(&self) {
        *self.0.lock().unwrap() = None;
    }

    pub(super) fn is_open(&self) -> bool {
        self.0.lock().unwrap().is_some()
    }

    /// Sends `message` on the open connection. It's lost if the connection
    /// ended, which the capability is told.
    pub(super) fn send(&self, message: Value) {
        let connection = self.0.lock().unwrap();
        let connection = connection
            .as_ref()
            .expect("The app server is only sent messages on an open connection");

        let _ = connection.to_app_server.send(message);
    }

    /// Takes the oldest message no hook took yet. There may be none for a
    /// capability message: a hook that waited for one ([`Self::receive`]) took
    /// it, or the connection it came on is closed.
    pub(super) fn take_received(&self) -> Option<Result<Value, Fault>> {
        let mut connection = self.0.lock().unwrap();

        connection.as_mut()?.from_app_server.try_recv().ok()
    }

    /// Waits for the oldest message no hook took yet on the open connection.
    pub(super) async fn receive(&self) -> Result<Value, Fault> {
        poll_fn(|context| {
            let mut connection = self.0.lock().unwrap();
            let connection = connection
                .as_mut()
                .expect("The app server is only waited for on an open connection");

            connection.from_app_server.poll_recv(context)
        })
        .await
        .unwrap_or(Err(ENDED))
    }
}

const ENDED: Fault = Fault::Guest("codex app server: Its connection ended");

/// Connects to the app server in the guest of `control`'s machine with `token`,
/// then sends it each of `outgoing`, and gives `receive` each message it
/// sends, until the connection ends, which gives the fault it ended with.
async fn carry(
    control: &Control,
    token: &str,
    mut outgoing: UnboundedReceiver<Value>,
    receive: &impl Fn(Result<Value, Fault>),
) -> Fault {
    let network = control
        .get_capability::<NetworkRelay>()
        .await
        .expect("Every machine has a network relay");
    let Some(stream) = network.connect(PORT).await else {
        return Fault::Guest("codex app server: It refused the connection");
    };
    let mut request = "ws://codex-app-server/"
        .into_client_request()
        .expect("The URL is a websocket's");
    let authorization = format!("Bearer {token}")
        .parse()
        .expect("A token is a header value");
    request.headers_mut().insert(AUTHORIZATION, authorization);
    let config = WebSocketConfig::default()
        .max_message_size(Some(MOST_MESSAGE_BYTES))
        .max_frame_size(Some(MOST_MESSAGE_BYTES));
    let Ok((socket, _)) =
        tokio_tungstenite::client_async_with_config(request, stream, Some(config)).await
    else {
        return Fault::Guest("codex app server: It refused the websocket");
    };
    let (mut to_app_server, mut from_app_server) = socket.split();

    let sending = async {
        while let Some(message) = outgoing.recv().await {
            let message = Message::text(message.to_string());
            if to_app_server.send(message).await.is_err() {
                break;
            }
        }

        ENDED
    };
    let receiving = async {
        while let Some(Ok(message)) = from_app_server.next().await {
            match message {
                Message::Text(text) => match serde_json::from_str(&text) {
                    Ok(message) => receive(Ok(message)),
                    Err(_) => return Fault::Guest("codex app server: A message that isn't JSON"),
                },
                Message::Ping(_) | Message::Pong(_) => {}
                Message::Binary(_) | Message::Close(_) | Message::Frame(_) => break,
            }
        }

        ENDED
    };

    tokio::select! {
        fault = sending => fault,
        fault = receiving => fault,
    }
}
