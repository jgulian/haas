use quinn::rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use rcgen::generate_simple_self_signed;

use super::manager::TunnelManager;

pub(crate) fn tunnel_certificate() -> (CertificateDer<'static>, PrivateKeyDer<'static>) {
    let certified = generate_simple_self_signed(vec!["haas".to_string()]).unwrap();
    let key = PrivatePkcs8KeyDer::from(certified.signing_key.serialize_der());

    (certified.cert.der().clone(), key.into())
}

#[tokio::test]
async fn a_message_reaches_the_other_end() {
    // Setup
    let (certificate, key) = tunnel_certificate();
    let listening = TunnelManager::bind(None, &certificate, &key);
    let opening = TunnelManager::bind(None, &certificate, &key);
    let mut listened = listening.listen(7, "tools");
    let opened = opening.open(listening.address(), 7, "tools");

    // Execution
    opened.to_other_end.send("hello".to_string()).await.unwrap();
    let heard: String = listened.from_other_end.recv().await.unwrap();

    // Checks
    assert_eq!(heard, "hello");
}

#[tokio::test]
async fn messages_go_both_ways() {
    // Setup
    let (certificate, key) = tunnel_certificate();
    let listening = TunnelManager::bind(None, &certificate, &key);
    let opening = TunnelManager::bind(None, &certificate, &key);
    let mut listened = listening.listen(7, "tools");
    let mut opened = opening.open(listening.address(), 7, "tools");

    // Execution
    opened
        .to_other_end
        .send("to the listener".to_string())
        .await
        .unwrap();
    listened
        .to_other_end
        .send("to the opener".to_string())
        .await
        .unwrap();
    let heard_by_listener: String = listened.from_other_end.recv().await.unwrap();
    let heard_by_opener: String = opened.from_other_end.recv().await.unwrap();

    // Checks
    assert_eq!(heard_by_listener, "to the listener");
    assert_eq!(heard_by_opener, "to the opener");
}

#[tokio::test]
async fn messages_arrive_once_and_in_order_across_a_reconnect() {
    // Setup
    let (certificate, key) = tunnel_certificate();
    let listening = TunnelManager::bind(None, &certificate, &key);
    let opening = TunnelManager::bind(None, &certificate, &key);
    let mut listened = listening.listen(7, "tools");
    let mut opened = opening.open(listening.address(), 7, "tools");
    opened.to_other_end.send(1u64).await.unwrap();
    let first: u64 = listened.from_other_end.recv().await.unwrap();

    // Execution
    opened.to_other_end.send(2u64).await.unwrap();
    let closed = opening.connections.lock().unwrap()[&listening.address()].clone();
    closed.close(0u32.into(), b"test");
    opened.to_other_end.send(3u64).await.unwrap();
    listened.to_other_end.send(4u64).await.unwrap();

    let second: u64 = listened.from_other_end.recv().await.unwrap();
    let third: u64 = listened.from_other_end.recv().await.unwrap();
    let fourth: u64 = opened.from_other_end.recv().await.unwrap();
    let reconnected = opening.connections.lock().unwrap()[&listening.address()].clone();

    // Checks
    assert_eq!((first, second, third, fourth), (1, 2, 3, 4));
    assert_ne!(reconnected.stable_id(), closed.stable_id());
}
