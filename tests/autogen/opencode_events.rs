use super::*;
use bytes::Bytes;
use serde_json::json;

#[test]
fn benchmark_message_parts_decode_without_tool_events() -> Result<()> {
    let root =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("benchmark/usage_data/created");
    let mut content = 0;
    let mut steps = 0;
    for filename in [
        "part_one_interactive.json",
        "part_one_non_interactive.json",
        "part_two.json",
        "part_three.json",
    ] {
        let recording: Value = serde_json::from_slice(&std::fs::read(root.join(filename))?)?;
        let mut decoder = Decoder::default();
        for message in recording["messages"].as_array().unwrap() {
            let id = message["info"]["sessionID"].as_str().unwrap();
            for event in decoder.decode(
                &json!({"type":"message.updated","properties":{"info":message["info"]}}),
                id,
            )? {
                assert_eq!(
                    serde_json::from_value::<Event>(serde_json::to_value(&event)?)?,
                    event
                );
            }
            for part in message["parts"].as_array().unwrap() {
                let events = decoder.decode(
                    &json!({"type":"message.part.updated","properties":{"part":part}}),
                    id,
                )?;
                if part["type"] == "tool" {
                    assert!(events.is_empty());
                }
                for event in events {
                    assert!(!matches!(
                        event,
                        Event::ToolRequested { .. } | Event::ToolFinished { .. }
                    ));
                    content += usize::from(matches!(event, Event::ContentUpdated { .. }));
                    steps += usize::from(matches!(event, Event::StepFinished { .. }));
                    assert_eq!(
                        serde_json::from_value::<Event>(serde_json::to_value(&event)?)?,
                        event
                    );
                }
            }
        }
    }
    assert!(content > 100);
    assert!(steps > 100);
    Ok(())
}

#[test]
fn errors_do_not_become_successful_turns_and_other_sessions_are_ignored() -> Result<()> {
    let mut decoder = Decoder::default();
    let busy =
        json!({"type":"session.status","properties":{"sessionID":"a","status":{"type":"busy"}}});
    assert!(decoder.decode(&busy, "other")?.is_empty());
    assert_eq!(
        decoder.decode(&busy, "a")?,
        [Event::TurnStarted { turn_id: None }]
    );
    assert!(decoder.decode(&busy, "a")?.is_empty());
    let failed = json!({"type":"session.error","properties":{"sessionID":"a","error":{"data":{"message":"model failed"}}}});
    assert_eq!(
        decoder.decode(&failed, "a")?,
        [Event::TurnFinished {
            turn_id: None,
            outcome: TurnOutcome::Failed {
                message: "model failed".into()
            }
        }]
    );
    assert!(
        decoder
            .decode(
                &json!({"type":"session.idle","properties":{"sessionID":"a"}}),
                "a"
            )?
            .is_empty()
    );
    Ok(())
}

#[test]
fn compaction_notification_does_not_claim_to_replace_context() -> Result<()> {
    let mut decoder = Decoder::default();
    let events = decoder.decode(
        &json!({"type":"session.compacted","properties":{"sessionID":"a"}}),
        "a",
    )?;
    assert_eq!(events, [Event::Compacted]);
    // Previously persisted bare notifications remain readable.
    assert_eq!(
        serde_json::from_value::<Event>(json!({"type":"compacted"}))?,
        events[0]
    );
    assert_eq!(
        serde_json::to_value(&events[0])?,
        json!({"type":"compacted"})
    );
    Ok(())
}

// Feed individual bytes to exercise SSE framing across arbitrary HTTP chunks.
async fn event_server(
    status: axum::http::StatusCode,
    body: &'static str,
) -> Result<(String, tokio::task::JoinHandle<()>)> {
    use axum::{Router, body::Body, routing::get};
    use std::convert::Infallible;

    let app = Router::new().route(
        "/event",
        get(move || async move {
            let chunks = futures_util::stream::iter(
                body.as_bytes()
                    .iter()
                    .map(|byte| Ok::<_, Infallible>(Bytes::copy_from_slice(&[*byte]))),
            );

            (
                status,
                [("content-type", "text/event-stream")],
                Body::from_stream(chunks),
            )
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", listener.local_addr()?);
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    Ok((url, server))
}

#[tokio::test]
async fn subscription_handles_fragmented_events_and_reports_disconnect() -> Result<()> {
    let body = concat!(
        ": heartbeat\r\n\r\n",
        "data: {\"type\":\"server.connected\"}\r\n\r\n",
        "data: {\"type\":\"session.idle\",\"properties\":{\"sessionID\":\"other\"}}\n\n",
        "data: {\"type\":\"session.status\",\n",
        "data: \"properties\":{\"sessionID\":\"a\",\"label\":\"café\"}}\n\n",
    );
    let (url, server) = event_server(axum::http::StatusCode::OK, body).await?;
    let result = timeout(Duration::from_secs(3), async {
        let mut events = subscribe(&Client::new(), &url, "a").await?;
        let event = events.recv().await.context("Missing event")??;
        assert_eq!(event["properties"]["label"], "café");
        assert!(events.recv().await.context("Missing disconnect")?.is_err());
        assert!(events.recv().await.is_none());

        Ok::<_, anyhow::Error>(())
    })
    .await;
    server.abort();

    result??;
    Ok(())
}

#[tokio::test]
async fn subscription_requires_application_readiness_and_success_status() -> Result<()> {
    for (status, body) in [
        (axum::http::StatusCode::OK, "data: {\"type\":\"wrong\"}\n\n"),
        (
            axum::http::StatusCode::SERVICE_UNAVAILABLE,
            "data: {\"type\":\"server.connected\"}\n\n",
        ),
    ] {
        let (url, server) = event_server(status, body).await?;
        let result = timeout(Duration::from_secs(3), subscribe(&Client::new(), &url, "a")).await;
        server.abort();
        assert!(result?.is_err());
    }

    Ok(())
}

#[tokio::test]
async fn dropping_subscription_closes_pending_http_body() -> Result<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", listener.local_addr()?);
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await?;
        let mut headers = Vec::new();

        while !headers.ends_with(b"\r\n\r\n") {
            headers.push(socket.read_u8().await?);
        }

        socket
            .write_all(
                concat!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n",
                    "Connection: close\r\n\r\n",
                    "data: {\"type\":\"server.connected\"}\n\n",
                )
                .as_bytes(),
            )
            .await?;

        // Leave the response open: dropping the receiver must cancel the read.
        let mut byte = [0];
        assert_eq!(socket.read(&mut byte).await?, 0);
        Ok::<_, anyhow::Error>(())
    });
    let result = timeout(Duration::from_secs(3), async {
        let events = subscribe(&Client::new(), &url, "a").await?;
        drop(events);
        Ok::<_, anyhow::Error>(())
    })
    .await;

    if result.is_err() || result.as_ref().is_ok_and(|result| result.is_err()) {
        server.abort();
    }
    result??;

    let mut server = server;
    let closed = timeout(Duration::from_secs(3), &mut server).await;
    server.abort();
    closed???;
    Ok(())
}
