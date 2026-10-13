//! A loopback Responses API endpoint. Harness runtimes send their model calls here instead of to
//! a provider, and each call waits until its session answers it with a model result's events.

#[cfg(test)]
mod tests;

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use axum::{
    Router,
    body::Body,
    extract::{DefaultBodyLimit, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::post,
};
use serde_json::Value;
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
    task::JoinHandle,
};

type Routes = Arc<Mutex<HashMap<String, mpsc::UnboundedSender<ModelCall>>>>;

pub(crate) struct Gateway {
    base_url: String,
    routes: Routes,
    server: JoinHandle<()>,
}

/// A model call waiting for its answer.
pub(crate) struct ModelCall {
    /// The Responses API request body, as a `Request::Model` carries it.
    pub(crate) body: Value,
    pub(crate) held: HeldCall,
}

/// The runtime's side of a model call it waits on. Dropping it fails the call in the runtime.
pub(crate) struct HeldCall {
    /// The headers the runtime sent the call with, such as its credentials, without those that
    /// describe only the hop to the gateway.
    pub(crate) headers: HeaderMap,
    reply: oneshot::Sender<Vec<Value>>,
}

/// The model calls routed to one key, until this is dropped.
pub(crate) struct ModelCalls {
    key: String,
    routes: Routes,
    // Identifies this registration, so dropping it never removes a newer one for the same key.
    sender: mpsc::UnboundedSender<ModelCall>,
    receiver: mpsc::UnboundedReceiver<ModelCall>,
}

#[derive(Clone)]
struct GatewayState {
    header: &'static str,
    routes: Routes,
}

impl Gateway {
    /// Serve on an ephemeral loopback port, routing each call by the value of `header`.
    pub(crate) async fn start(header: &'static str) -> Result<Self, ()> {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .map_err(|error| tracing::error!("Bind the model gateway: {error}"))?;
        let address = listener
            .local_addr()
            .map_err(|error| tracing::error!("Read the model gateway address: {error}"))?;
        let routes = Routes::default();
        let app = Router::new()
            .route("/v1/responses", post(respond))
            // A body holds the whole conversation, images included.
            .layer(DefaultBodyLimit::disable())
            .with_state(GatewayState {
                header,
                routes: routes.clone(),
            });
        let server = tokio::spawn(async move {
            if let Err(error) = axum::serve(listener, app).await {
                tracing::error!("Model gateway stopped: {error}");
            }
        });

        Ok(Self {
            base_url: format!("http://{address}/v1"),
            routes,
            server,
        })
    }

    /// The base URL a Responses API client appends `/responses` to.
    pub(crate) fn base_url(&self) -> &str {
        &self.base_url
    }

    /// Receive the calls routed to `key`, replacing any earlier receiver for it.
    pub(crate) fn calls(&self, key: &str) -> ModelCalls {
        let (sender, receiver) = mpsc::unbounded_channel();
        self.routes
            .lock()
            .expect("gateway routes lock")
            .insert(key.to_owned(), sender.clone());
        ModelCalls {
            key: key.to_owned(),
            routes: self.routes.clone(),
            sender,
            receiver,
        }
    }
}

impl Drop for Gateway {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl HeldCall {
    /// Answer the call with a model result's events. A runtime that stopped waiting ignores
    /// them.
    pub(crate) fn answer(self, events: Vec<Value>) {
        let _ = self.reply.send(events);
    }
}

impl ModelCalls {
    pub(crate) async fn next(&mut self) -> Option<ModelCall> {
        self.receiver.recv().await
    }
}

impl Drop for ModelCalls {
    fn drop(&mut self) {
        let mut routes = self.routes.lock().expect("gateway routes lock");
        if routes
            .get(&self.key)
            .is_some_and(|sender| sender.same_channel(&self.sender))
        {
            routes.remove(&self.key);
        }
    }
}

/// Answers a call nobody serves with `410 Gone`, which no provider client retries: a session that
/// was dropped or frozen leaves the runtime's loop waiting on its call, and the loop must end.
async fn respond(
    State(state): State<GatewayState>,
    mut headers: HeaderMap,
    body: String,
) -> Response {
    let Some(key) = headers
        .get(state.header)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned)
    else {
        return (
            StatusCode::BAD_REQUEST,
            format!("Missing {} header", state.header),
        )
            .into_response();
    };
    let body: Value = match serde_json::from_str(&body) {
        Ok(body) => body,
        Err(error) => return (StatusCode::BAD_REQUEST, error.to_string()).into_response(),
    };
    let Some(sender) = state
        .routes
        .lock()
        .expect("gateway routes lock")
        .get(&key)
        .cloned()
    else {
        return (StatusCode::GONE, format!("No session serves {key}")).into_response();
    };
    let (reply, answer) = oneshot::channel();
    for hop in [
        header::HOST,
        header::CONTENT_LENGTH,
        header::CONNECTION,
        header::TRANSFER_ENCODING,
        header::ACCEPT_ENCODING,
    ] {
        headers.remove(hop);
    }
    let call = ModelCall {
        body,
        held: HeldCall { headers, reply },
    };
    if sender.send(call).is_err() {
        return (StatusCode::GONE, format!("Session {key} stopped")).into_response();
    }
    let Ok(result) = answer.await else {
        return (StatusCode::GONE, "The model call was abandoned").into_response();
    };

    let mut stream = String::new();
    for event in &result {
        if let Some(kind) = event.get("type").and_then(Value::as_str) {
            stream.push_str(&format!("event: {kind}\n"));
        }
        stream.push_str(&format!("data: {event}\n\n"));
    }
    (
        [(header::CONTENT_TYPE, "text/event-stream")],
        Body::from(stream),
    )
        .into_response()
}
