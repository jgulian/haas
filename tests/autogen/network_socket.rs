use super::*;
use crate::network::{LocalNetworkManager, NetworkManager};
use tokio::time::{Duration, timeout};

#[tokio::test]
async fn frames_cross_socket_pair_and_attachment_can_be_replaced() -> Result<()> {
    let (manager, mut sessions) = LocalNetworkManager::new();
    let id = manager.create().await?;
    let mut session = sessions.recv().await.unwrap();
    let (peer, adapter) = SocketAdapter::start(manager.attach(id).await?)?;
    let mut peer = UnixStream::from_std(std::os::unix::net::UnixStream::from(peer))?;

    peer.write_all(&[0, 0]).await?;
    peer.write_all(&[0, 3, 1]).await?;
    peer.write_all(&[2, 3, 0, 0, 0, 2, 4, 5]).await?;
    assert_eq!(session.outbound.recv().await.unwrap(), &[1, 2, 3][..]);
    assert_eq!(session.outbound.recv().await.unwrap(), &[4, 5][..]);

    session.inbound.send(Bytes::from_static(&[6, 7, 8])).await?;
    let mut frame = [0; 7];
    peer.read_exact(&mut frame).await?;
    assert_eq!(frame, [0, 0, 0, 3, 6, 7, 8]);

    adapter.close().await?;
    assert_eq!(peer.read(&mut frame).await?, 0);
    let _replacement = manager.attach(id).await?;
    manager.close(id).await?;

    Ok(())
}

#[tokio::test]
async fn invalid_or_truncated_frames_disconnect() -> Result<()> {
    for data in [&[0, 1, 0, 1][..], &[0, 0, 0, 0], &[0, 0], &[0, 0, 0, 3, 1]] {
        let (manager, mut sessions) = LocalNetworkManager::new();
        let id = manager.create().await?;
        let _session = sessions.recv().await.unwrap();
        let (peer, mut adapter) = SocketAdapter::start(manager.attach(id).await?)?;
        let mut peer = UnixStream::from_std(std::os::unix::net::UnixStream::from(peer))?;
        peer.write_all(data).await?;
        peer.shutdown().await?;
        assert!(
            timeout(Duration::from_secs(2), &mut adapter.task)
                .await??
                .is_err()
        );
        let _replacement = manager.attach(id).await?;
        manager.close(id).await?;
    }

    Ok(())
}

#[tokio::test]
async fn session_close_stops_a_blocked_socket_reader() -> Result<()> {
    let (manager, mut sessions) = LocalNetworkManager::new();
    let id = manager.create().await?;
    let _session = sessions.recv().await.unwrap();
    let (peer, mut adapter) = SocketAdapter::start(manager.attach(id).await?)?;
    let _peer = peer;
    manager.close(id).await?;
    timeout(Duration::from_secs(2), &mut adapter.task).await???;

    Ok(())
}
