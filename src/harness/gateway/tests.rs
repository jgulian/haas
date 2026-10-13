use serde_json::json;

use super::*;

async fn post(gateway: &Gateway, key: Option<&str>) -> reqwest::Response {
    let mut request = reqwest::Client::new()
        .post(format!("{}/responses", gateway.base_url()))
        .json(&json!({ "model": "m", "input": [] }));
    if let Some(key) = key {
        request = request.header("x-route", key);
    }
    request.send().await.unwrap()
}

#[tokio::test]
async fn a_call_waits_for_its_result_and_streams_it() {
    let gateway = Gateway::start("x-route").await.unwrap();
    let mut calls = gateway.calls("a");
    let response = tokio::spawn({
        let url = format!("{}/responses", gateway.base_url());
        async move {
            reqwest::Client::new()
                .post(url)
                .header("x-route", "a")
                .header("authorization", "Bearer secret")
                .json(&json!({ "model": "m", "input": [] }))
                .send()
                .await
                .unwrap()
        }
    });

    let call = calls.next().await.unwrap();
    assert_eq!(call.body, json!({ "model": "m", "input": [] }));
    // The runtime's own headers are held for sending the call on; the hop's are not.
    assert_eq!(call.held.headers["authorization"], "Bearer secret");
    assert!(!call.held.headers.contains_key("host"));
    assert!(!call.held.headers.contains_key("content-length"));
    let events = vec![
        json!({ "type": "response.created", "response": { "id": "r" } }),
        json!({ "type": "response.completed", "response": { "id": "r" } }),
    ];
    call.held.answer(events);

    let response = response.await.unwrap();
    assert_eq!(response.headers()["content-type"], "text/event-stream");
    assert_eq!(
        response.text().await.unwrap(),
        "event: response.created\ndata: {\"response\":{\"id\":\"r\"},\"type\":\"response.created\"}\n\n\
         event: response.completed\ndata: {\"response\":{\"id\":\"r\"},\"type\":\"response.completed\"}\n\n"
    );
}

#[tokio::test]
async fn calls_without_a_live_route_fail() {
    let gateway = Gateway::start("x-route").await.unwrap();
    assert_eq!(post(&gateway, None).await.status(), StatusCode::BAD_REQUEST);
    assert_eq!(post(&gateway, Some("a")).await.status(), StatusCode::GONE);

    let mut calls = gateway.calls("a");
    let url = format!("{}/responses", gateway.base_url());
    let response = tokio::spawn(async move {
        reqwest::Client::new()
            .post(url)
            .header("x-route", "a")
            .json(&json!({}))
            .send()
            .await
            .unwrap()
    });
    // Dropping the reply abandons the call.
    drop(calls.next().await.unwrap());
    assert_eq!(response.await.unwrap().status(), StatusCode::GONE);
}

#[tokio::test]
async fn dropping_an_old_receiver_keeps_a_newer_one() {
    let gateway = Gateway::start("x-route").await.unwrap();
    let old = gateway.calls("a");
    let _new = gateway.calls("a");
    drop(old);
    assert!(gateway.routes.lock().unwrap().contains_key("a"));
}

#[tokio::test]
async fn a_call_larger_than_axums_default_limit_arrives() {
    let gateway = Gateway::start("x-route").await.unwrap();
    let mut calls = gateway.calls("a");
    let image = format!("data:image/png;base64,{}", "A".repeat(3 * 1024 * 1024));
    let body = json!({ "model": "m", "input": [{ "type": "input_image", "image_url": image }] });
    let url = format!("{}/responses", gateway.base_url());
    tokio::spawn(async move {
        reqwest::Client::new()
            .post(url)
            .header("x-route", "a")
            .json(&body)
            .send()
            .await
            .unwrap()
    });

    let call = calls.next().await.unwrap();
    assert_eq!(
        call.body["input"][0]["image_url"].as_str().unwrap().len(),
        image.len()
    );
}
