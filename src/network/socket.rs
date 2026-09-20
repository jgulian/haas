use std::os::fd::OwnedFd;

use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
    task::JoinHandle,
};

use super::NetworkAttachment;

const MAX_FRAME: usize = 65536;

pub(crate) struct SocketAdapter {
    task: JoinHandle<Result<()>>,
}

impl SocketAdapter {
    pub(crate) fn start(attachment: NetworkAttachment) -> Result<(OwnedFd, Self)> {
        let (stream, peer) = UnixStream::pair()?;
        let peer = peer.into_std()?.into();
        let task = tokio::spawn(async move { exchange(stream, attachment).await });

        Ok((peer, Self { task }))
    }

    pub(crate) async fn close(mut self) -> Result<()> {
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
            let length = u32::try_from(frame.len()).context("Outbound frame is too large")?;
            writer.write_all(&length.to_be_bytes()).await?;
            writer.write_all(&frame).await?;
        }

        Ok(())
    };

    tokio::select! {
        result = from_qemu => result,
        result = to_qemu => result,
        _ = attachment.outbound.closed() => Ok(()),
    }
}

#[cfg(test)]
#[path = "../../tests/autogen/network_socket.rs"]
mod tests;
