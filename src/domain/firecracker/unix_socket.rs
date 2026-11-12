//! Firecracker's transport: a Unix socket that Firecracker connects to for each vsock connection
//! the guest makes to the host.

use std::{
    net::Shutdown,
    os::fd::OwnedFd,
    path::Path,
    sync::{Arc, Mutex},
};

use socket2::Socket;
use tokio::{net::UnixListener, sync::mpsc};

use crate::domain::{Fault, channel::Stream};

/// A listener for the guest's connections, which can end the one the guest made last.
pub(super) struct UnixSocketListener {
    /// The host's end of the guest's last connection, which stays open here until
    /// `end_connection` or the guest's next connection.
    connection: Arc<Mutex<Option<Socket>>>,
}

impl UnixSocketListener {
    /// Before Firecracker starts. It listens on `path` until the connections it returns are
    /// dropped.
    pub(super) fn listen(
        path: &Path,
    ) -> Result<(UnixSocketListener, mpsc::Receiver<Stream>), Fault> {
        let listener = UnixListener::bind(path)
            .map_err(|_| Fault::Domain("firecracker: Listening on the Unix socket failed"))?;
        let connection = Arc::new(Mutex::new(None));
        let (accepted, connections) = mpsc::channel(1);
        tokio::spawn(accept(listener, connection.clone(), accepted));

        Ok((UnixSocketListener { connection }, connections))
    }

    /// Ends the guest's last connection, which its reader sees as the guest closing it. It's for
    /// a snapshot, which takes the guest's end of the connection away while Firecracker leaves
    /// the host's end open. Called before the guest runs again, the connection has ended before
    /// the guest makes its next one.
    pub(super) fn end_connection(&self) {
        let connection = self
            .connection
            .lock()
            .expect("Nothing panics with the connection locked")
            .take();
        if let Some(connection) = connection {
            connection
                .shutdown(Shutdown::Both)
                .expect("A Unix socket can be shut down");
        }
    }
}

/// Hands every connection to `listener` to `accepted`, and keeps `connection` the last of them,
/// until `accepted` is closed.
async fn accept(
    listener: UnixListener,
    connection: Arc<Mutex<Option<Socket>>>,
    accepted: mpsc::Sender<Stream>,
) {
    loop {
        let next = tokio::select! {
            next = listener.accept() => next,
            () = accepted.closed() => return,
        };
        let (stream, _) = next.expect("Accepting on a listening Unix socket never fails");
        let stream = stream
            .into_std()
            .expect("An accepted socket can be handed on");
        let socket = Socket::from(OwnedFd::from(stream));
        let kept = socket.try_clone().expect("A socket's fd can be duplicated");
        *connection
            .lock()
            .expect("Nothing panics with the connection locked") = Some(kept);

        if accepted.send(Stream::new(socket)).await.is_err() {
            return;
        }
    }
}
