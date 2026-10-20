#[cfg(test)]
mod tests;

use anyhow::{Context, Result, bail, ensure};
use serde_json::{Value, json};
use std::{path::Path, sync::Arc};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines},
    net::{
        UnixStream,
        unix::{OwnedReadHalf, OwnedWriteHalf},
    },
    time::timeout,
};

use super::{super::host::CONTROL_TIMEOUT, Sockets};

/// The QMP socket of one running QEMU process.
///
/// Hides the QMP handshake: each request opens its own connection, so callers
/// never hold connection state.
pub(in super::super) struct Qmp {
    /// Shared with [`super::Qga`], so the socket's directory lasts as long as either client.
    sockets: Arc<Sockets>,
}

impl Qmp {
    pub(super) fn new(sockets: &Arc<Sockets>) -> Self {
        Self {
            sockets: Arc::clone(sockets),
        }
    }

    pub(in super::super) fn socket(&self) -> &Path {
        self.sockets.qmp()
    }

    /// Runs one QMP command and returns its `return` value.
    ///
    /// # Errors
    /// - Connection failures, a malformed reply, a QMP error reply, or no reply within
    ///   [`CONTROL_TIMEOUT`].
    pub(in super::super) async fn execute(&self, command: &str, arguments: Value) -> Result<Value> {
        timeout(
            CONTROL_TIMEOUT,
            qmp_request(self.sockets.qmp(), command, arguments),
        )
        .await
        .context("QMP timeout")?
    }
}

// Connecting per command keeps QMP stateless: QEMU serves one QMP client at a
// time, so a held connection would lock out external clients.
pub(super) async fn qmp_request(path: &Path, command: &str, arguments: Value) -> Result<Value> {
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
