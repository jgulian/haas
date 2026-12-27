use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};

use smoltcp::iface::SocketHandle;
use smoltcp::socket::tcp;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use crate::gateway::Shared;

/// A connection between the guest and a socket of the gateway's, as a byte
/// stream. Dropping it closes the connection, once the guest has been sent what
/// was written. When the response to a request the gateway serves was written, a
/// flush is done once the guest has all of it ([`Shared::poll_delivered`]).
pub struct GuestStream {
    pub(crate) shared: Arc<Shared>,
    pub(crate) socket: SocketHandle,
}

impl Drop for GuestStream {
    fn drop(&mut self) {
        self.shared.change_socket(self.socket, tcp::Socket::close);
        self.shared.end(self.socket);
    }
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
        let delivered = ready!(self.shared.poll_delivered(self.socket, context));

        Poll::Ready(if delivered {
            Ok(())
        } else {
            Err(io::ErrorKind::BrokenPipe.into())
        })
    }

    fn poll_shutdown(self: Pin<&mut Self>, _context: &mut Context) -> Poll<io::Result<()>> {
        self.shared.change_socket(self.socket, tcp::Socket::close);

        Poll::Ready(Ok(()))
    }
}
