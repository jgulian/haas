use super::{LocalNetworkManager, NetworkManager};
use anyhow::Result;
use bytes::Bytes;
use std::time::Duration;
use tokio::time::timeout;

#[tokio::test]
async fn sessions_route_frames_independently() -> Result<()> {
    let (manager, mut sessions) = LocalNetworkManager::new();
    let manager: &dyn NetworkManager = &manager;
    let first = manager.create().await?;
    let second = manager.create().await?;
    assert_ne!(first, second);
    let mut first_relay = sessions.recv().await.unwrap();
    let mut second_relay = sessions.recv().await.unwrap();
    assert_eq!(first_relay.id, first);
    assert_eq!(second_relay.id, second);
    let mut first_worker = manager.attach(first).await?;
    let mut second_worker = manager.attach(second).await?;

    first_worker
        .outbound
        .send(Bytes::from_static(b"one"))
        .await?;
    second_worker
        .outbound
        .send(Bytes::from_static(b"two"))
        .await?;
    assert_eq!(first_relay.outbound.recv().await.unwrap(), b"one"[..]);
    assert_eq!(second_relay.outbound.recv().await.unwrap(), b"two"[..]);

    first_relay
        .inbound
        .send(Bytes::from_static(b"reply-one"))
        .await?;
    second_relay
        .inbound
        .send(Bytes::from_static(b"reply-two"))
        .await?;
    assert_eq!(first_worker.inbound.recv().await.unwrap(), b"reply-one"[..]);
    assert_eq!(
        second_worker.inbound.recv().await.unwrap(),
        b"reply-two"[..]
    );

    manager.close(first).await?;
    manager.close(second).await?;

    Ok(())
}

#[tokio::test]
async fn relay_survives_replacement_and_old_senders_are_disconnected() -> Result<()> {
    let (manager, mut sessions) = LocalNetworkManager::new();
    let id = manager.create().await?;
    let mut relay = sessions.recv().await.unwrap();
    let worker = manager.attach(id).await?;
    assert!(manager.attach(id).await.is_err());
    let stale_sender = worker.outbound.clone();
    drop(worker);

    let mut replacement = manager.attach(id).await?;
    timeout(Duration::from_secs(2), stale_sender.closed()).await?;
    assert!(
        stale_sender
            .send(Bytes::from_static(b"stale"))
            .await
            .is_err()
    );
    relay
        .inbound
        .send(Bytes::from_static(b"still-connected"))
        .await?;
    assert_eq!(
        replacement.inbound.recv().await.unwrap(),
        b"still-connected"[..]
    );
    replacement
        .outbound
        .send(Bytes::from_static(b"resumed"))
        .await?;
    assert_eq!(relay.outbound.recv().await.unwrap(), b"resumed"[..]);

    manager.close(id).await?;

    Ok(())
}

#[tokio::test]
async fn detached_sessions_buffer_with_backpressure() -> Result<()> {
    let (manager, mut sessions) = LocalNetworkManager::new();
    let id = manager.create().await?;
    let relay = sessions.recv().await.unwrap();
    let mut count = 0;
    while relay
        .inbound
        .try_send(Bytes::from_static(b"queued"))
        .is_ok()
    {
        count += 1;
        assert!(count < 10000, "inbound queue must be bounded");
    }
    assert!(count > 0);

    let mut worker = manager.attach(id).await?;
    for _ in 0..count {
        assert_eq!(worker.inbound.recv().await.unwrap(), b"queued"[..]);
    }
    manager.close(id).await?;

    Ok(())
}

#[tokio::test]
async fn close_disconnects_both_ends_and_prevents_reattachment() -> Result<()> {
    let (manager, mut sessions) = LocalNetworkManager::new();
    let id = manager.create().await?;
    let mut relay = sessions.recv().await.unwrap();
    let mut worker = manager.attach(id).await?;

    manager.close(id).await?;
    assert!(worker.outbound.send(Bytes::new()).await.is_err());
    assert!(worker.inbound.recv().await.is_none());
    assert!(relay.inbound.send(Bytes::new()).await.is_err());
    assert!(relay.outbound.recv().await.is_none());
    assert!(manager.attach(id).await.is_err());
    manager.close(id).await?;

    Ok(())
}

#[tokio::test]
async fn missing_relay_rejects_session_creation() {
    let (manager, sessions) = LocalNetworkManager::new();
    drop(sessions);
    assert!(manager.create().await.is_err());
}

#[tokio::test]
async fn dropping_manager_disconnects_active_attachments() -> Result<()> {
    let (manager, mut sessions) = LocalNetworkManager::new();
    let id = manager.create().await?;
    let mut relay = sessions.recv().await.unwrap();
    let mut worker = manager.attach(id).await?;
    drop(manager);

    timeout(Duration::from_secs(2), worker.outbound.closed()).await?;
    assert!(worker.inbound.recv().await.is_none());
    assert!(relay.outbound.recv().await.is_none());
    assert!(relay.inbound.send(Bytes::new()).await.is_err());

    Ok(())
}
