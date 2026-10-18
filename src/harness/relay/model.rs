//! The harness manager as a harness's model provider: a Responses API endpoint whose calls are
//! request bodies exactly as the harness sent them, answered with server-sent events. Start at
//! [`start`].

use anyhow::Result;
use axum::{
    Router,
    body::Bytes,
    extract::State,
    http::{StatusCode, header::CONTENT_TYPE},
    response::{IntoResponse, Response},
    routing::post,
};
use serde_json::Value;
use tokio::sync::mpsc;

use super::{Call, Relay, ask};

/// A Responses API endpoint. Its URL is the base URL to configure the harness's model provider
/// with, and each call is answered with each server-sent event's `data`, in order.
pub(in crate::harness) type ModelRelay = Relay<Value, Vec<Value>>;

/// Starts the endpoint, serving `POST /v1/responses`.
///
/// # Errors
/// No port can be bound.
pub(in crate::harness) async fn start() -> Result<ModelRelay> {
    Relay::start("http", "/v1", |calls| {
        Router::new()
            .route("/v1/responses", post(respond))
            .with_state(calls)
    })
    .await
}

/// Asks for a call's answer and streams it back. A call dropped unanswered fails, and the harness
/// retries it.
async fn respond(
    State(calls): State<mpsc::Sender<Call<Value, Vec<Value>>>>,
    body: Bytes,
) -> Response {
    let body = match serde_json::from_slice(&body) {
        Ok(body) => body,
        Err(error) => return (StatusCode::BAD_REQUEST, error.to_string()).into_response(),
    };
    let Some(events) = ask(&calls, body).await else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let stream: String = events
        .iter()
        .map(|event| format!("data: {event}\n\n"))
        .collect();
    ([(CONTENT_TYPE, "text/event-stream")], stream).into_response()
}
