use std::future::IntoFuture;

use axum::http::HeaderMap;
use axum::{Json, Router, routing};
use reqwest::Client;
use tokio::net::TcpListener;

use super::{SESSION_HEADER, call_remote_model};
use open_responses::{Request, Response};

#[tokio::test]
async fn a_model_call_names_its_session_in_a_header() {
    // Setup: a model that answers with the session its request named, as the response's ID
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/v1/responses", listener.local_addr().unwrap());
    let model = Router::new().route(
        "/v1/responses",
        routing::post(|headers: HeaderMap| async move {
            let session = headers
                .get(SESSION_HEADER)
                .map(|session| session.to_str().unwrap().to_owned());
            Json(Response {
                id: session.unwrap_or_default(),
                ..Response::default()
            })
        }),
    );
    tokio::spawn(axum::serve(listener, model).into_future());
    let request: Request = serde_json::from_str("{}").unwrap();

    // Execution
    let (_, response) = call_remote_model(Client::new(), url, "test".into(), 42, 1, request).await;

    // Checks
    assert_eq!(response.id, "42");
}
