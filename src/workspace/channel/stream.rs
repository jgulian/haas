//! A connected stream socket for the runtime, and reading one line from it.
use std::{
    io::{self, Read, Write},
    pin::Pin,
    task::{Context, Poll, ready},
};

use socket2::Socket;
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncWrite, ReadBuf, unix::AsyncFd};

/// The longest line either end sends or accepts, newline included. A message is parsed whole,
/// so a channel sends large data as several messages.
pub(super) const MAX_LINE: usize = 1024 * 1024;

/// A connected, non-blocking stream socket, such as a vsock connection, as the runtime's
/// reader and writer.
pub(super) struct Stream(AsyncFd<Socket>);

/// What [`read_line`] found.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum LineRead {
    /// A whole line, newline included.
    Line,
    /// The other end closed the stream, perhaps in the middle of a line.
    Closed,
    /// More than [`MAX_LINE`] bytes without a newline.
    Oversize,
}

impl Stream {
    /// # Panics
    /// - `socket` can't be registered with the runtime.
    pub(super) fn new(socket: Socket) -> Self {
        Self(AsyncFd::new(socket).expect("A non-blocking socket registers with the runtime"))
    }
}

impl AsyncRead for Stream {
    fn poll_read(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        loop {
            let mut guard = ready!(self.0.poll_read_ready(context))?;
            let unfilled = buffer.initialize_unfilled();
            if let Ok(read) = guard.try_io(|socket| socket.get_ref().read(unfilled)) {
                buffer.advance(read?);
                return Poll::Ready(Ok(()));
            }
        }
    }
}

impl AsyncWrite for Stream {
    fn poll_write(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        loop {
            let mut guard = ready!(self.0.poll_write_ready(context))?;
            if let Ok(written) = guard.try_io(|socket| socket.get_ref().write(bytes)) {
                return Poll::Ready(written);
            }
        }
    }

    fn poll_flush(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

/// Reads the rest of the next line of `reader` into `line`. Cancelling it loses nothing, since
/// what it read stays in `line`; the caller clears `line` once it has taken the line.
///
/// # Errors
/// - Reading fails, as when a restore resets the connection.
pub(super) async fn read_line(
    reader: &mut (impl AsyncBufRead + Unpin),
    line: &mut Vec<u8>,
) -> io::Result<LineRead> {
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            return Ok(LineRead::Closed);
        }

        let (taken, whole) = match available.iter().position(|byte| *byte == b'\n') {
            Some(end) => (end + 1, true),
            None => (available.len(), false),
        };
        line.extend_from_slice(&available[..taken]);
        reader.consume(taken);
        if whole {
            return Ok(LineRead::Line);
        }
        if line.len() > MAX_LINE {
            return Ok(LineRead::Oversize);
        }
    }
}
