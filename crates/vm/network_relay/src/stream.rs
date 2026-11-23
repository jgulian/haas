use std::{
    io,
    pin::Pin,
    task::{Context, Poll, ready},
};

use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    sync::mpsc,
};

use super::Command;

pub struct RelayStream {
    connection: u64,
    incoming: mpsc::UnboundedReceiver<Vec<u8>>,
    unread: Vec<u8>,
    commands: mpsc::UnboundedSender<Command>,
    closed: bool,
}

impl RelayStream {
    pub(super) fn new(
        connection: u64,
        commands: mpsc::UnboundedSender<Command>,
    ) -> (RelayStream, mpsc::UnboundedSender<Vec<u8>>) {
        let (incoming, received) = mpsc::unbounded_channel();
        let stream = RelayStream {
            connection,
            incoming: received,
            unread: Vec::new(),
            commands,
            closed: false,
        };

        (stream, incoming)
    }

    pub fn connection(&self) -> u64 {
        self.connection
    }

    fn close(&mut self) {
        if !self.closed {
            self.closed = true;
            let _ = self.commands.send(Command::Close {
                connection: self.connection,
            });
        }
    }
}

impl AsyncRead for RelayStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        while self.unread.is_empty() {
            match ready!(self.incoming.poll_recv(context)) {
                Some(bytes) => self.unread = bytes,
                None => return Poll::Ready(Ok(())),
            }
        }
        let taken = self.unread.len().min(buffer.remaining());
        buffer.put_slice(&self.unread[..taken]);
        self.unread.drain(..taken);

        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for RelayStream {
    fn poll_write(
        self: Pin<&mut Self>,
        _context: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let data = Command::Data {
            connection: self.connection,
            bytes: bytes.to_vec(),
        };
        if self.closed || self.commands.send(data).is_err() {
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }

        Poll::Ready(Ok(bytes.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.close();

        Poll::Ready(Ok(()))
    }
}

impl Drop for RelayStream {
    fn drop(&mut self) {
        self.close();
    }
}
