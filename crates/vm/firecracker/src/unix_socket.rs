//! Firecracker's transport: a Unix socket that Firecracker connects to for each
//! vsock connection the guest makes to the host.

use std::mem;
use std::net::Shutdown;
use std::os::fd::OwnedFd;
use std::path::Path;
use std::sync::{Arc, Mutex, Weak};

use socket2::Socket;
use tokio::net::UnixListener;
use tokio::sync::mpsc;

use domain::Fault;
use stream::Stream;

/// A listener for the guest's connections, which can end the ones that are
/// open.
pub(super) struct UnixSocketListener {
    /// The host's end of each of the guest's connections since
    /// `end_connections`. One whose stream was dropped is forgotten at the
    /// guest's next connection.
    connections: Arc<Mutex<Vec<Weak<Socket>>>>,
}

impl UnixSocketListener {
    /// Before Firecracker starts. It listens on `path` until the connections it
    /// returns are dropped.
    pub(super) fn listen(
        path: &Path,
    ) -> Result<(UnixSocketListener, mpsc::Receiver<Stream>), Fault> {
        let listener = UnixListener::bind(path)
            .map_err(|_| Fault::Domain("firecracker: Listening on the Unix socket failed"))?;
        let connections = Arc::new(Mutex::new(Vec::new()));
        let (accepted, streams) = mpsc::channel(1);
        tokio::spawn(accept(listener, connections.clone(), accepted));

        Ok((UnixSocketListener { connections }, streams))
    }

    /// Ends every connection of the guest's that's open, which each one's
    /// reader sees as the guest closing it. It's for a snapshot, which
    /// takes the guest's end of each connection away while Firecracker
    /// leaves the host's end open. Called before the guest runs again, they
    /// have ended before the guest makes its next ones.
    pub(super) fn end_connections(&self) {
        let mut connections = self
            .connections
            .lock()
            .expect("Nothing panics with the connections locked");

        for connection in mem::take(&mut *connections) {
            if let Some(connection) = connection.upgrade() {
                connection
                    .shutdown(Shutdown::Both)
                    .expect("A Unix socket can be shut down");
            }
        }
    }
}

/// Hands every connection to `listener` to `accepted`, and keeps each in
/// `connections` while its stream lives, until `accepted` is closed.
async fn accept(
    listener: UnixListener,
    connections: Arc<Mutex<Vec<Weak<Socket>>>>,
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
        let socket = Arc::new(Socket::from(OwnedFd::from(stream)));
        {
            let mut connections = connections
                .lock()
                .expect("Nothing panics with the connections locked");
            connections.retain(|connection| connection.strong_count() > 0);
            connections.push(Arc::downgrade(&socket));
        }

        if accepted.send(Stream::new(socket)).await.is_err() {
            return;
        }
    }
}
