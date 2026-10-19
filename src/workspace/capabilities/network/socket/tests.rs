use super::*;
use crate::workspace::capabilities::network::CHANNEL_CAPACITY;
use tokio::sync::mpsc;
use tokio::time::{Duration, timeout};

#[tokio::test]
async fn frames_cross_socket_pair_until_closed() -> Result<()> {
    let (outbound, mut from_guest) = mpsc::channel(CHANNEL_CAPACITY);
    let (to_guest, inbound) = mpsc::channel(CHANNEL_CAPACITY);
    let (peer, adapter) = SocketAdapter::start(NetworkAttachment { outbound, inbound })?;
    let mut peer = UnixStream::from_std(std::os::unix::net::UnixStream::from(peer))?;

    peer.write_all(&[0, 0]).await?;
    peer.write_all(&[0, 3, 1]).await?;
    peer.write_all(&[2, 3, 0, 0, 0, 2, 4, 5]).await?;
    assert_eq!(from_guest.recv().await.unwrap(), &[1, 2, 3][..]);
    assert_eq!(from_guest.recv().await.unwrap(), &[4, 5][..]);

    to_guest.send(Bytes::from_static(&[6, 7, 8])).await?;
    let mut frame = [0; 7];
    peer.read_exact(&mut frame).await?;
    assert_eq!(frame, [0, 0, 0, 3, 6, 7, 8]);

    adapter.close().await?;
    assert_eq!(peer.read(&mut frame).await?, 0);
    assert!(from_guest.recv().await.is_none());

    Ok(())
}

#[tokio::test]
async fn invalid_or_truncated_frames_disconnect() -> Result<()> {
    for data in [&[0, 1, 0, 1][..], &[0, 0, 0, 0], &[0, 0], &[0, 0, 0, 3, 1]] {
        let (outbound, _from_guest) = mpsc::channel(CHANNEL_CAPACITY);
        let (_to_guest, inbound) = mpsc::channel(CHANNEL_CAPACITY);
        let (peer, mut adapter) = SocketAdapter::start(NetworkAttachment { outbound, inbound })?;
        let mut peer = UnixStream::from_std(std::os::unix::net::UnixStream::from(peer))?;
        peer.write_all(data).await?;
        peer.shutdown().await?;
        assert!(
            timeout(Duration::from_secs(2), &mut adapter.task)
                .await??
                .is_err()
        );
    }

    Ok(())
}

#[tokio::test]
async fn a_closed_relay_stops_a_blocked_socket_reader() -> Result<()> {
    let (outbound, from_guest) = mpsc::channel(CHANNEL_CAPACITY);
    let (_to_guest, inbound) = mpsc::channel(CHANNEL_CAPACITY);
    let (peer, mut adapter) = SocketAdapter::start(NetworkAttachment { outbound, inbound })?;
    let _peer = peer;
    drop(from_guest);
    timeout(Duration::from_secs(2), &mut adapter.task).await???;

    Ok(())
}

#[tokio::test]
async fn an_exit_with_frames_unread_ends_the_exchange() -> Result<()> {
    let (outbound, _from_guest) = mpsc::channel(CHANNEL_CAPACITY);
    let (to_guest, inbound) = mpsc::channel(CHANNEL_CAPACITY);
    let (peer, mut adapter) = SocketAdapter::start(NetworkAttachment { outbound, inbound })?;
    let mut peer = UnixStream::from_std(std::os::unix::net::UnixStream::from(peer))?;
    // The first frame arriving shows the adapter is writing; the second is left unread.
    to_guest.send(Bytes::from_static(&[1, 2, 3])).await?;
    to_guest.send(Bytes::from_static(&[4, 5, 6])).await?;
    let mut frame = [0; 7];
    timeout(Duration::from_secs(2), peer.read_exact(&mut frame)).await??;
    assert_eq!(frame, [0, 0, 0, 3, 1, 2, 3]);
    drop(peer);
    timeout(Duration::from_secs(2), &mut adapter.task).await???;

    Ok(())
}
