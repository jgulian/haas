#[cfg(test)]
mod tests;

use anyhow::{Context, Result, bail, ensure};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines},
    net::{
        UnixStream,
        unix::{OwnedReadHalf, OwnedWriteHalf},
    },
    time::timeout,
};

use super::super::host::CONTROL_TIMEOUT;

/// The QMP socket of one running QEMU process.
///
/// Hides the QMP handshake: each request opens its own connection, so callers
/// never hold connection state.
pub(crate) struct Qmp {
    socket: PathBuf,
}

impl Qmp {
    pub(crate) fn new(socket: PathBuf) -> Self {
        Self { socket }
    }

    pub(crate) fn socket(&self) -> &Path {
        &self.socket
    }

    /// Runs one QMP command and returns its `return` value.
    ///
    /// # Errors
    /// - Connection failures, a malformed reply, a QMP error reply, or no reply within
    ///   [`CONTROL_TIMEOUT`].
    pub(crate) async fn execute(&self, command: &str, arguments: Value) -> Result<Value> {
        timeout(
            CONTROL_TIMEOUT,
            qmp_request(&self.socket, command, arguments),
        )
        .await
        .context("QMP timeout")?
    }

    /// The host port QEMU bound for guest SSH. QMP has no structured query for user-mode
    /// forwards, so this reads the `info usernet` table.
    pub(crate) async fn ssh_port(&self) -> Result<u16> {
        let table = self
            .execute(
                "human-monitor-command",
                json!({ "command-line": "info usernet" }),
            )
            .await?;

        forwarded_ssh_port(table.as_str().context("info usernet returned no text")?)
    }
}

// Connecting per command keeps QMP stateless: QEMU serves one QMP client at a
// time, so a held connection would lock out external clients such as qemu-profile.
pub(crate) async fn qmp_request(path: &Path, command: &str, arguments: Value) -> Result<Value> {
    let (reader, mut writer) = UnixStream::connect(path).await?.into_split();
    let mut lines = BufReader::new(reader).lines();
    let greeting: Value =
        serde_json::from_str(&lines.next_line().await?.context("QMP greeting missing")?)?;
    ensure!(greeting.get("QMP").is_some(), "invalid QMP greeting");

    qmp_execute(&mut writer, &mut lines, 0, "qmp_capabilities", json!({})).await?;
    qmp_execute(&mut writer, &mut lines, 1, command, arguments).await
}

/// Skips asynchronous events until the reply with `id` arrives.
async fn qmp_execute(
    writer: &mut OwnedWriteHalf,
    lines: &mut Lines<BufReader<OwnedReadHalf>>,
    id: u32,
    command: &str,
    arguments: Value,
) -> Result<Value> {
    let mut bytes =
        serde_json::to_vec(&json!({ "execute": command, "arguments": arguments, "id": id }))?;
    bytes.push(b'\n');
    writer.write_all(&bytes).await?;

    loop {
        let line = lines.next_line().await?.context("QMP disconnected")?;

        let reply: Value = serde_json::from_str(&line)?;
        if reply["id"] == id {
            if let Some(error) = reply.get("error") {
                bail!("QMP {command}: {error}");
            }

            return reply.get("return").cloned().context("QMP return missing");
        }
    }
}

fn forwarded_ssh_port(table: &str) -> Result<u16> {
    table
        .lines()
        .map(|line| line.split_whitespace().collect::<Vec<_>>())
        .find_map(|fields| match fields.as_slice() {
            ["TCP[HOST_FORWARD]", _, _, port, _, "22", ..] => Some(port.parse()),
            _ => None,
        })
        .context("QEMU reported no SSH forward")?
        .context("Invalid SSH forward port")
}
