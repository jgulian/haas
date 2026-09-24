use anyhow::{Context, Result, bail, ensure};
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::UnixStream,
    time::timeout,
};

/// Resets the agent's JSON parser and marks the start of a `guest-sync-delimited` reply.
const DELIMITER: u8 = 0xFF;

/// The host end of qemu-guest-agent's virtio-serial channel.
pub(super) struct Agent {
    socket: PathBuf,
}

impl Agent {
    pub(super) fn new(socket: PathBuf) -> Self {
        Self { socket }
    }

    pub(super) async fn freeze(&self) -> Result<()> {
        self.execute("guest-fsfreeze-freeze").await?;

        Ok(())
    }

    pub(super) async fn thaw(&self) -> Result<()> {
        self.execute("guest-fsfreeze-thaw").await?;

        Ok(())
    }

    pub(super) async fn frozen(&self) -> Result<bool> {
        Ok(self.execute("guest-fsfreeze-status").await? == "frozen")
    }

    async fn execute(&self, command: &str) -> Result<Value> {
        timeout(
            Duration::from_secs(30),
            agent_request(&self.socket, command),
        )
        .await
        .context(
            "qemu-guest-agent did not answer; the QEMU backend requires a guest image \
             running it on org.qemu.guest_agent.0 (build one with qemu-image)",
        )?
        .with_context(|| format!("guest agent {command}"))
    }
}

// Like QMP, one connection per command: the chardev serves one client at a time.
async fn agent_request(path: &Path, command: &str) -> Result<Value> {
    let mut stream = BufReader::new(UnixStream::connect(path).await?);
    let id = SystemTime::now().duration_since(UNIX_EPOCH)?.subsec_nanos();

    let mut sync = vec![DELIMITER];
    sync.extend(serde_json::to_vec(
        &json!({ "execute": "guest-sync-delimited", "arguments": { "id": id } }),
    )?);
    sync.push(b'\n');
    stream.get_mut().write_all(&sync).await?;

    // Replies to commands of earlier, abandoned connections may still be queued.
    loop {
        let mut stale = Vec::new();
        ensure!(
            stream.read_until(DELIMITER, &mut stale).await? > 0,
            "guest agent disconnected"
        );

        let reply = read_line(&mut stream).await?;
        if serde_json::from_slice::<Value>(&reply).is_ok_and(|reply| reply["return"] == id) {
            break;
        }
    }

    let mut request = serde_json::to_vec(&json!({ "execute": command }))?;
    request.push(b'\n');
    stream.get_mut().write_all(&request).await?;

    let reply: Value = serde_json::from_slice(&read_line(&mut stream).await?)?;
    if let Some(error) = reply.get("error") {
        bail!("{error}");
    }

    reply
        .get("return")
        .cloned()
        .context("guest agent return missing")
}

async fn read_line(stream: &mut BufReader<UnixStream>) -> Result<Vec<u8>> {
    let mut line = Vec::new();
    ensure!(
        stream.read_until(b'\n', &mut line).await? > 0,
        "guest agent disconnected"
    );

    Ok(line)
}
