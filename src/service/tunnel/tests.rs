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
    let listened = listening.listen(7, "tools");
    let opened = opening.open(listening.address(), 7, "tools");

    // Execution
    opened.send("hello".to_string()).await;
    let heard: String = listened.receive().await;

    // Checks
    assert_eq!(heard, "hello");
}

#[tokio::test]
async fn messages_and_calls_go_both_ways() {
    // Setup
    let (certificate, key) = tunnel_certificate();
    let listening = TunnelManager::bind(None, &certificate, &key);
    let opening = TunnelManager::bind(None, &certificate, &key);
    let listened = listening.listen(7, "tools");
    let opened = opening.open(listening.address(), 7, "tools");

    // Execution
    opened.send("to the listener".to_string()).await;
    listened.send("to the opener".to_string()).await;
    let heard_by_listener: String = listened.receive().await;
    let heard_by_opener: String = opened.receive().await;

    let (listener_answer, ()) = tokio::join!(
        opened.remote::<String, String>("ask the listener".to_string()),
        listened.answer(|request: String| format!("the listener heard: {request}")),
    );
    let (opener_answer, ()) = tokio::join!(
        listened.remote::<String, String>("ask the opener".to_string()),
        opened.answer(|request: String| format!("the opener heard: {request}")),
    );

    // Checks
    assert_eq!(heard_by_listener, "to the listener");
    assert_eq!(heard_by_opener, "to the opener");
    assert_eq!(listener_answer, "the listener heard: ask the listener");
    assert_eq!(opener_answer, "the opener heard: ask the opener");
}

#[tokio::test]
async fn messages_arrive_once_and_in_order_across_a_reconnect() {
    // Setup
    let (certificate, key) = tunnel_certificate();
    let listening = TunnelManager::bind(None, &certificate, &key);
    let opening = TunnelManager::bind(None, &certificate, &key);
    let listened = listening.listen(7, "tools");
    let opened = opening.open(listening.address(), 7, "tools");
    opened.send(1u64).await;
    let first: u64 = listened.receive().await;

    // Execution
    opened.send(2u64).await;
    let closed = opening.connections.lock().unwrap()[&listening.address()].clone();
    closed.close(0u32.into(), b"test");
    opened.send(3u64).await;
    listened.send(4u64).await;

    let second: u64 = listened.receive().await;
    let third: u64 = listened.receive().await;
    let fourth: u64 = opened.receive().await;
    let reconnected = opening.connections.lock().unwrap()[&listening.address()].clone();

    // Checks
    assert_eq!((first, second, third, fourth), (1, 2, 3, 4));
    assert_ne!(reconnected.stable_id(), closed.stable_id());
}
