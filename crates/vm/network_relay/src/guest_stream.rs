use std::io;
use std::mem;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, ready};

use smoltcp::iface::SocketHandle;
use smoltcp::socket::tcp;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use crate::gateway::Shared;

/// The guest's connection that a socket of the gateway's ends, as a byte stream.
/// A flush is done once the guest has acknowledged every byte written, so the
/// exchanges whose replies were written before it are then forgotten.
pub(crate) struct GuestStream {
    pub(crate) shared: Arc<Shared>,
    pub(crate) socket: SocketHandle,
    /// The IDs of the exchanges whose replies are being written, which whoever
    /// writes a reply adds before writing it.
    pub(crate) delivering: Arc<Mutex<Vec<u64>>>,
}

impl AsyncRead for GuestStream {
    fn poll_read(
        self: Pin<&mut Self>,
        context: &mut Context,
        buffer: &mut ReadBuf,
    ) -> Poll<io::Result<()>> {
        let received = ready!(
            self.shared
                .poll_receive(self.socket, buffer.remaining(), context)
        );
        if let Some(bytes) = received {
            buffer.put_slice(&bytes);
        }

        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for GuestStream {
    fn poll_write(
        self: Pin<&mut Self>,
        context: &mut Context,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let sent = ready!(self.shared.poll_send(self.socket, bytes, context));

        Poll::Ready(sent.ok_or_else(|| io::ErrorKind::BrokenPipe.into()))
    }

    fn poll_flush(self: Pin<&mut Self>, context: &mut Context) -> Poll<io::Result<()>> {
        let mut delivering = self.delivering.lock().unwrap();
        if delivering.is_empty() {
            return Poll::Ready(Ok(()));
        }
        let acknowledged = ready!(self.shared.poll_acknowledged(self.socket, context));
        if !acknowledged {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        for id in mem::take(&mut *delivering) {
            self.shared.exchanges.remove(id);
        }

        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _context: &mut Context) -> Poll<io::Result<()>> {
        self.shared.change_socket(self.socket, tcp::Socket::close);

        Poll::Ready(Ok(()))
    }
}
