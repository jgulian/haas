#[cfg(test)]
mod tests;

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

use super::super::host::CONTROL_TIMEOUT;

/// Resets the agent's JSON parser and marks the start of a `guest-sync-delimited` reply.
const DELIMITER: u8 = 0xFF;

/// The host end of qemu-guest-agent's virtio-serial channel.
///
/// Hides the agent's resynchronization: replies left over from abandoned requests are
/// skipped before each command.
pub(crate) struct GuestAgent {
    socket: PathBuf,
}

impl GuestAgent {
    pub(crate) fn new(socket: PathBuf) -> Self {
        Self { socket }
    }

    /// Whether the agent answers within `limit`. It starts on its own schedule, which can be
    /// after the guest's SSH.
    pub(crate) async fn answers(&self, limit: Duration) -> bool {
        matches!(
            timeout(limit, agent_request(&self.socket, "guest-ping", &json!({}))).await,
            Ok(Ok(_))
        )
    }

    pub(crate) async fn freeze(&self) -> Result<()> {
        self.execute("guest-fsfreeze-freeze", json!({})).await?;

        Ok(())
    }

    pub(crate) async fn thaw(&self) -> Result<()> {
        self.execute("guest-fsfreeze-thaw", json!({})).await?;

        Ok(())
    }

    /// The guest's clock, in nanoseconds since the Unix epoch.
    ///
    /// # Errors
    /// - The agent fails, or answers with something other than a non-negative integer.
    pub(crate) async fn time(&self) -> Result<u64> {
        self.execute("guest-get-time", json!({}))
            .await?
            .as_u64()
            .context("guest-get-time returned no time")
    }

    /// Sets the guest's clock, and its hardware clock, to `nanos` since the Unix epoch.
    ///
    /// # Errors
    /// - The agent fails, for example because the guest can't set its hardware clock.
    pub(crate) async fn set_time(&self, nanos: u64) -> Result<()> {
        self.execute("guest-set-time", json!({ "time": nanos }))
            .await?;

        Ok(())
    }

    async fn execute(&self, command: &str, arguments: Value) -> Result<Value> {
        timeout(
            CONTROL_TIMEOUT,
            agent_request(&self.socket, command, &arguments),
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
async fn agent_request(path: &Path, command: &str, arguments: &Value) -> Result<Value> {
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

    let mut request = serde_json::to_vec(&json!({ "execute": command, "arguments": arguments }))?;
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
