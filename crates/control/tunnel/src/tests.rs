use std::time::Duration;

use rmpv::Value;
use tokio::time::timeout;

use super::manager::TunnelManager;
use super::{Tunnel, TunnelClosed};

#[tokio::test]
async fn a_message_reaches_the_other_end() {
    // Setup
    let (certificate, key) = testing::tunnel_certificate();
    let listening = TunnelManager::bind(None, &certificate, &key);
    let opening = TunnelManager::bind(None, &certificate, &key);
    let mut listened = Tunnel::new(listening.listen("tools"));
    let mut opened = Tunnel::new(opening.open(listening.address(), "tools"));

    // Execution
    opened.to_other_end.send(Value::from("hello"));
    let heard = listened.from_other_end.receive().await.unwrap();

    // Checks
    assert_eq!(heard, Value::from("hello"));
}

#[tokio::test]
async fn messages_go_both_ways() {
    // Setup
    let (certificate, key) = testing::tunnel_certificate();
    let listening = TunnelManager::bind(None, &certificate, &key);
    let opening = TunnelManager::bind(None, &certificate, &key);
    let mut listened = Tunnel::new(listening.listen("tools"));
    let mut opened = Tunnel::new(opening.open(listening.address(), "tools"));

    // Execution
    opened.to_other_end.send(Value::from("to the listener"));
    listened.to_other_end.send(Value::from("to the opener"));
    let heard_by_listener = listened.from_other_end.receive().await.unwrap();
    let heard_by_opener = opened.from_other_end.receive().await.unwrap();

    // Checks
    assert_eq!(heard_by_listener, Value::from("to the listener"));
    assert_eq!(heard_by_opener, Value::from("to the opener"));
}

#[tokio::test]
async fn messages_arrive_once_and_in_order_across_a_reconnect() {
    // Setup
    let (certificate, key) = testing::tunnel_certificate();
    let listening = TunnelManager::bind(None, &certificate, &key);
    let opening = TunnelManager::bind(None, &certificate, &key);
    let mut listened = Tunnel::new(listening.listen("tools"));
    let mut opened = Tunnel::new(opening.open(listening.address(), "tools"));
    opened.to_other_end.send(Value::from(1u64));
    let first = listened.from_other_end.receive().await.unwrap();

    // Execution
    opened.to_other_end.send(Value::from(2u64));
    let closed = opening.connections.lock().unwrap()[&listening.address()].clone();
    closed.close(0u32.into(), b"test");
    opened.to_other_end.send(Value::from(3u64));
    listened.to_other_end.send(Value::from(4u64));

    let second = listened.from_other_end.receive().await.unwrap();
    let third = listened.from_other_end.receive().await.unwrap();
    let fourth = opened.from_other_end.receive().await.unwrap();
    let reconnected = opening.connections.lock().unwrap()[&listening.address()].clone();

    // Checks
    assert_eq!(
        (first, second, third, fourth),
        (
            Value::from(1u64),
            Value::from(2u64),
            Value::from(3u64),
            Value::from(4u64),
        )
    );
    assert_ne!(reconnected.stable_id(), closed.stable_id());
}

#[tokio::test]
async fn checkpointing_stops_when_the_other_end_closes() {
    // Setup
    let (certificate, key) = testing::tunnel_certificate();
    let listening = TunnelManager::bind(None, &certificate, &key);
    let opening = TunnelManager::bind(None, &certificate, &key);
    let mut listened = Tunnel::new(listening.listen("tools"));
    let mut opened = Tunnel::new(opening.open(listening.address(), "tools"));
    opened.to_other_end.send(Value::from("hello"));
    let _ = listened.from_other_end.receive().await.unwrap();

    // Execution
    drop(opened);
    let saved = timeout(Duration::from_secs(5), listened.checkpoint())
        .await
        .expect("checkpoint finishes once the other end closes");

    // Checks
    assert_eq!(saved.err(), Some(TunnelClosed));
}
