use std::{os::fd::OwnedFd, path::Path};

use socket2::Socket;
use tokio::{net::UnixListener, sync::mpsc};

use crate::domain::Fault;

pub(crate) fn listen(path: &Path) -> Result<mpsc::Receiver<Socket>, Fault> {
    let listener = UnixListener::bind(path)
        .map_err(|_| Fault::Domain("channel: Listening on the Unix socket failed"))?;
    let (accepted, connections) = mpsc::channel(1);
    tokio::spawn(accept(listener, accepted));

    Ok(connections)
}

async fn accept(listener: UnixListener, accepted: mpsc::Sender<Socket>) {
    loop {
        let connection = tokio::select! {
            connection = listener.accept() => connection,
            () = accepted.closed() => return,
        };
        let (stream, _) = connection.expect("Accepting on a listening Unix socket never fails");
        let stream = stream
            .into_std()
            .expect("An accepted socket can be handed on");
        if accepted
            .send(Socket::from(OwnedFd::from(stream)))
            .await
            .is_err()
        {
            return;
        }
    }
}
