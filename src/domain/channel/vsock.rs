//! QEMU's transport: a vhost-vsock CID of the VM's own, and a listener that takes connections only
//! from it.

use std::io;

use socket2::{Domain, SockAddr, Socket, Type};
use tokio::{
    io::{Interest, unix::AsyncFd},
    sync::mpsc,
};

use crate::domain::DomainFault;

/// The vsock address that listens on every CID of the host.
const ANY_CID: u32 = u32::MAX;

/// The lowest CID a VM draws. The host listens on port = CID, and ports below 1024 need
/// `CAP_NET_BIND_SERVICE`.
const LOWEST_CID: u32 = 1024;

/// A VM's vsock CID, and a listener that only accepts connections from it.
pub(crate) struct VsockListener {
    pub(crate) cid: u32,
}

impl VsockListener {
    /// Before QEMU starts. It draws a CID whose port is free on this host, and listens on it
    /// until the connections it returns are dropped.
    pub(crate) fn listen() -> Result<(VsockListener, mpsc::Receiver<Socket>), DomainFault> {
        let (cid, socket) = loop {
            let cid = fastrand::u32(LOWEST_CID..ANY_CID);
            let socket = Socket::new(Domain::VSOCK, Type::STREAM, None)
                .map_err(|error| DomainFault(format!("/dev/vhost-vsock: {error}")))?;
            match socket.bind(&SockAddr::vsock(ANY_CID, cid)) {
                Ok(()) => break (cid, socket),
                Err(error) if error.kind() == io::ErrorKind::AddrInUse => continue,
                Err(error) => return Err(DomainFault(format!("/dev/vhost-vsock: {error}"))),
            }
        };
        socket
            .listen(16)
            .map_err(|error| DomainFault(format!("/dev/vhost-vsock: {error}")))?;
        socket
            .set_nonblocking(true)
            .map_err(|error| DomainFault(format!("/dev/vhost-vsock: {error}")))?;
        let listener = AsyncFd::new(socket)
            .map_err(|error| DomainFault(format!("/dev/vhost-vsock: {error}")))?;
        let (accepted, connections) = mpsc::channel(1);
        tokio::spawn(accept(listener, cid, accepted));

        Ok((VsockListener { cid }, connections))
    }
}

/// Hands every connection to `listener` whose peer is `cid` to `accepted`, until `accepted` is
/// closed, so another guest on the host can't speak for this one.
async fn accept(listener: AsyncFd<Socket>, cid: u32, accepted: mpsc::Sender<Socket>) {
    loop {
        let connection = tokio::select! {
            connection = listener.async_io(Interest::READABLE, |listener| listener.accept()) => {
                connection
            }
            () = accepted.closed() => return,
        };
        let (socket, peer) = match connection {
            Ok(connection) => connection,
            Err(error) if error.kind() == io::ErrorKind::ConnectionAborted => continue,
            Err(error) => panic!("Accepting on a listening vsock socket never fails: {error}"),
        };
        let peer = peer.as_vsock_address().map(|(peer, _)| peer);
        if peer != Some(cid) {
            tracing::warn!("Refused a guest channel to CID {cid}'s port from {peer:?}");
            continue;
        }

        socket
            .set_nonblocking(true)
            .expect("An accepted socket can be made non-blocking");
        if accepted.send(socket).await.is_err() {
            return;
        }
    }
}
