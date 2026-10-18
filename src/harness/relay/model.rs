//! The harness manager as a harness's model provider: a Responses API endpoint that hands each
//! call to its owner and streams back the owner's answer. The owner decides what answering
//! means, so the same relay serves a test's scripted replies and, through the log, a real model;
//! each call arriving is also the signal that the harness is about to call its model. Start at
//! [`ModelRelay::start`].

use std::net::{Ipv4Addr, SocketAddr};

use anyhow::{Context, Result};
use axum::{
    Router,
    body::Bytes,
    extract::State,
    http::{StatusCode, header::CONTENT_TYPE},
    response::{IntoResponse, Response},
    routing::post,
};
use serde_json::Value;
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
    task::JoinHandle,
};

/// A Responses API endpoint on localhost, where each `POST /v1/responses` becomes a
/// [`ModelCall`]. Owns the server, stopped on drop.
pub(in crate::harness) struct ModelRelay {
    address: SocketAddr,
    calls: mpsc::Receiver<ModelCall>,
    server: JoinHandle<std::io::Result<()>>,
}

/// One Responses API call: the request body exactly as the harness sent it, waiting for its
/// answer.
pub(in crate::harness) struct ModelCall {
    pub(in crate::harness) body: Value,
    reply: oneshot::Sender<Vec<Value>>,
}

impl ModelRelay {
    /// Starts the endpoint on a free port.
    ///
    /// # Errors
    /// No port can be bound.
    pub(in crate::harness) async fn start() -> Result<Self> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .await
            .context("bind the model provider")?;
        let address = listener.local_addr()?;
        let (sender, calls) = mpsc::channel(1);
        let router = Router::new()
            .route("/v1/responses", post(respond))
            .with_state(sender);
        let server = tokio::spawn(async move { axum::serve(listener, router).await });
        Ok(Self {
            address,
            calls,
            server,
        })
    }

    /// The base URL to configure the harness's model provider with.
    pub(in crate::harness) fn base_url(&self) -> String {
        format!("http://{}/v1", self.address)
    }

    /// The next model call. Cancel safe.
    ///
    /// # Errors
    /// The server stopped.
    pub(in crate::harness) async fn next_call(&mut self) -> Result<ModelCall> {
        self.calls
            .recv()
            .await
            .context("the model provider stopped")
    }
}

impl Drop for ModelRelay {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl ModelCall {
    /// Answers the call with `events`, each one server-sent event's `data`, in order.
    pub(in crate::harness) fn answer(self, events: Vec<Value>) {
        // Fails only once Codex has given up on the call, and then nobody waits for the answer.
        let _ = self.reply.send(events);
    }
}

/// Hands a call to [`ModelRelay::next_call`] and streams its answer back. A call dropped
/// unanswered fails, and Codex retries it.
async fn respond(State(calls): State<mpsc::Sender<ModelCall>>, body: Bytes) -> Response {
    let body = match serde_json::from_slice(&body) {
        Ok(body) => body,
        Err(error) => return (StatusCode::BAD_REQUEST, error.to_string()).into_response(),
    };
    let (reply, answer) = oneshot::channel();
    if calls.send(ModelCall { body, reply }).await.is_err() {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    let Ok(events) = answer.await else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let stream: String = events
        .iter()
        .map(|event| format!("data: {event}\n\n"))
        .collect();
    ([(CONTENT_TYPE, "text/event-stream")], stream).into_response()
}
