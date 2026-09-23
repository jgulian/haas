use anyhow::{Context, Result, bail, ensure};
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines},
    net::{
        UnixStream,
        unix::{OwnedReadHalf, OwnedWriteHalf},
    },
    time::{sleep, timeout},
};

const POLL_INTERVAL: Duration = Duration::from_millis(50);

/// The QMP socket of one running QEMU process.
pub(super) struct Qmp {
    socket: PathBuf,
}

impl Qmp {
    pub(super) fn new(socket: PathBuf) -> Self {
        Self { socket }
    }

    pub(super) fn socket(&self) -> &Path {
        &self.socket
    }

    pub(super) async fn execute(&self, command: &str, arguments: Value) -> Result<Value> {
        timeout(
            Duration::from_secs(30),
            qmp_request(&self.socket, command, arguments),
        )
        .await
        .context("QMP timeout")?
    }
}

// Connecting per command keeps QMP stateless: QEMU serves one QMP client at a
// time, so a held connection would lock out external clients such as qemu-profile.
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

/// Retries `attempt` every poll interval until it yields a value.
pub(super) async fn poll<T, F>(
    limit: Duration,
    message: &'static str,
    mut attempt: impl FnMut() -> F,
) -> Result<T>
where
    F: Future<Output = Result<Option<T>>>,
{
    timeout(limit, async {
        loop {
            if let Some(value) = attempt().await? {
                return Ok(value);
            }

            sleep(POLL_INTERVAL).await;
        }
    })
    .await
    .context(message)?
}
