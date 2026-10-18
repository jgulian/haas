//! Carries Ethernet frames between QEMU's stream network and a relay's attachment. Start at
//! [`SocketAdapter::start`].
#[cfg(test)]
mod tests;

use std::{io::ErrorKind, os::fd::OwnedFd};

use anyhow::{Result, ensure};
use bytes::Bytes;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
    task::JoinHandle,
};

use tracing::instrument;

use super::NetworkAttachment;

const MAX_FRAME: usize = 65536;

/// The task carrying one QEMU process's data card frames to and from its relay, which ends when
/// QEMU closes its end or the adapter is closed or dropped.
pub(crate) struct SocketAdapter {
    task: JoinHandle<Result<()>>,
}

impl SocketAdapter {
    /// Starts carrying `attachment`'s frames over a new socket pair, and returns the end QEMU
    /// takes.
    ///
    /// # Errors
    /// - The socket pair can't be created.
    #[instrument(skip_all)]
    pub(super) fn start(attachment: NetworkAttachment) -> Result<(OwnedFd, Self)> {
        let (stream, peer) = UnixStream::pair()?;
        let peer = peer.into_std()?.into();
        let task = tokio::spawn(async move { exchange(stream, attachment).await });

        Ok((peer, Self { task }))
    }

    /// Stops the task and waits for it to end.
    ///
    /// # Errors
    /// - The task failed before it was stopped.
    #[instrument(skip_all)]
    pub(super) async fn close(mut self) -> Result<()> {
        self.task.abort();
        match (&mut self.task).await {
            Ok(result) => result,
            Err(error) if error.is_cancelled() => Ok(()),
            Err(error) => Err(error.into()),
        }
    }
}

impl Drop for SocketAdapter {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn exchange(stream: UnixStream, mut attachment: NetworkAttachment) -> Result<()> {
    let (mut reader, mut writer) = stream.into_split();
    let from_qemu = async {
        loop {
            let mut header = [0; 4];
            if reader.read(&mut header[..1]).await? == 0 {
                return Ok(());
            }
            reader.read_exact(&mut header[1..]).await?;
            let length = u32::from_be_bytes(header) as usize;
            ensure!(
                (1..=MAX_FRAME).contains(&length),
                "Invalid QEMU frame length: {length}"
            );
            let mut frame = vec![0; length];
            reader.read_exact(&mut frame).await?;
            if attachment.outbound.send(Bytes::from(frame)).await.is_err() {
                return Ok(());
            }
        }
    };
    let to_qemu = async {
        while let Some(frame) = attachment.inbound.recv().await {
            ensure!(
                (1..=MAX_FRAME).contains(&frame.len()),
                "Invalid outbound frame length: {}",
                frame.len()
            );
            writer
                .write_all(&(frame.len() as u32).to_be_bytes())
                .await?;
            writer.write_all(&frame).await?;
        }

        Ok(())
    };

    let result = tokio::select! {
        result = from_qemu => result,
        result = to_qemu => result,
        _ = attachment.outbound.closed() => Ok(()),
    };
    // QEMU's exit resets the socket when frames are still queued in either direction; that
    // ends the exchange as the end of the stream does.
    result.or_else(|error| match error.downcast_ref::<std::io::Error>() {
        Some(io)
            if matches!(
                io.kind(),
                ErrorKind::ConnectionReset | ErrorKind::BrokenPipe
            ) =>
        {
            Ok(())
        }
        _ => Err(error),
    })
}
