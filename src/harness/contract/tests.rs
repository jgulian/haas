use axum::http::{HeaderMap, HeaderValue, StatusCode};
use reqwest::Client;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::net::Ipv4Addr;
use tokio::net::TcpSocket;

use super::{Event, NativeCall, Request, Response};
use crate::harness::test_support::endpoint;

fn call(url: String) -> NativeCall {
    let mut headers = HeaderMap::new();
    headers.insert("authorization", HeaderValue::from_static("Bearer secret"));
    NativeCall { url, headers }
}

/// Every fixture decodes as `T` and encodes back unchanged.
fn round_trips<T: Serialize + DeserializeOwned>(fixtures: &Value) {
    for fixture in fixtures.as_array().unwrap() {
        let decoded: T = serde_json::from_value(fixture.clone()).unwrap();
        assert_eq!(&serde_json::to_value(decoded).unwrap(), fixture);
    }
}

#[test]
fn the_shared_fixtures_round_trip() {
    let fixtures: Value =
        serde_json::from_str(include_str!("../../../tests/fixtures/event_data.json")).unwrap();

    // A request row's `event_data` is the request with the harness's `native` key beside it.
    let requests: Vec<Value> = fixtures["requests"]
        .as_array()
        .unwrap()
        .iter()
        .map(|fixture| {
            let mut request = fixture.clone();
            assert!(request.as_object_mut().unwrap().remove("native").is_some());
            request
        })
        .collect();
    round_trips::<Request>(&Value::Array(requests));
    round_trips::<Response>(&fixtures["responses"]);
    let events: Vec<Value> = fixtures["logs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|log| log["event"].clone())
        .collect();
    round_trips::<Option<Event>>(&Value::Array(events));
}

#[test]
fn harness_only_variants_encode_like_the_shared_ones() {
    let requests = serde_json::json!([
        { "type": "workspace", "tool": "metadata" },
        { "type": "workspace", "tool": "clock" },
        {
            "type": "workspace", "tool": "shell", "argv": ["bash", "-c", "ls"], "workdir": "/workspace",
            "after_exit": "kill_group",
        },
        { "type": "workspace", "tool": "write_stdin", "session_id": 3, "yield_time_ms": 250 },
        { "type": "agent", "agent": "spawn", "prompt": "Say hi", "fork": "all" },
        { "type": "agent", "agent": "list" },
        { "type": "client", "name": "question", "arguments": { "questions": [] } },
    ]);
    let responses = serde_json::json!([
        { "type": "workspace", "result": { "metadata": {
            "directory": "/workspace", "git_root": null, "platform": "linux",
        }}, "command_time": { "step_ms": 0, "total_ms": 0 } },
        { "type": "workspace", "result": { "clock": 1_790_794_175_829_u64 },
          "command_time": { "step_ms": 0, "total_ms": 1200 } },
        { "type": "workspace",
          "result": { "command": { "output": "a\n", "exit_code": 0, "wall_time_ms": 3 } },
          "command_time": { "step_ms": 3, "total_ms": 1203 } },
        { "type": "workspace", "result": { "error": "unknown session 7" },
          "command_time": { "step_ms": 0, "total_ms": 1203 } },
        { "type": "agent", "agent": "spawned", "thread": 12 },
        { "type": "agent", "agent": "notify", "thread": 12, "status": { "completed": "Done." } },
    ]);

    round_trips::<Request>(&requests);
    round_trips::<Response>(&responses);
}

#[tokio::test]
async fn a_native_call_sends_the_body_with_the_runtimes_headers_and_returns_each_event() {
    let reply = "event: response.created\ndata: {\"type\":\"response.created\"}\n\n\
                 event: response.completed\r\ndata: {\"type\":\r\ndata: \"response.completed\"}\r\n\r\n\
                 data: [DONE]\n\n";
    let (url, received) = endpoint(StatusCode::OK, reply).await;
    let body = json!({ "model": "gpt-5", "input": [], "stream": true });

    let events = call(url).send(&Client::new(), &body).await;
    assert_eq!(
        events,
        [
            json!({ "type": "response.created" }),
            json!({ "type": "response.completed" }),
        ]
    );
    let received = received.lock().unwrap();
    assert_eq!(received.len(), 1);
    assert_eq!(received[0].0["authorization"], "Bearer secret");
    assert_eq!(received[0].1, body);
}

#[tokio::test]
async fn a_refused_or_unreachable_native_call_is_answered_with_one_error_event() {
    let (url, _) = endpoint(StatusCode::UNAUTHORIZED, "token expired").await;
    let events = call(url.clone()).send(&Client::new(), &json!({})).await;
    assert_eq!(
        json!(events),
        json!([{
            "type": "error",
            "message": format!("{url} answered 401 Unauthorized: token expired"),
        }])
    );

    let (url, _) = endpoint(StatusCode::OK, "data: not json\n\n").await;
    let events = call(url).send(&Client::new(), &json!({})).await;
    assert_eq!(
        json!(events),
        json!([{
            "type": "error",
            "message": "The model stream sent an event that is not JSON: expected ident at line 1 \
                        column 2",
        }])
    );

    // Bound, so no one else takes the port, but never listening, so it refuses.
    let refusing = TcpSocket::new_v4().unwrap();
    refusing.bind((Ipv4Addr::LOCALHOST, 0).into()).unwrap();
    let closed = format!("http://{}/responses", refusing.local_addr().unwrap());
    let events = call(closed.clone()).send(&Client::new(), &json!({})).await;
    assert_eq!(
        json!(events),
        json!([{
            "type": "error",
            "message": format!(
                "Send the model call to {closed}: error sending request for url ({closed})"
            ),
        }])
    );
}
