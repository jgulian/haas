use anyhow::{Context, Result, ensure};
use haas::workspace::Qemu;
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines},
    net::{
        UnixStream,
        unix::{OwnedReadHalf, OwnedWriteHalf},
    },
};

/// Pin the transfer cap and record the full effective migration configuration.
pub(super) async fn configure(vm: &Qemu, max_bandwidth: u64) -> Result<Value> {
    let socket = UnixStream::connect(vm.qmp_socket_path()).await?;
    let (read, mut write) = socket.into_split();
    let mut lines = BufReader::new(read).lines();
    lines.next_line().await?.context("QMP greeting missing")?;

    execute(&mut write, &mut lines, 1, "qmp_capabilities", json!({})).await?;
    execute(
        &mut write,
        &mut lines,
        2,
        "migrate-set-parameters",
        json!({"max-bandwidth": max_bandwidth}),
    )
    .await?;
    execute(
        &mut write,
        &mut lines,
        3,
        "query-migrate-parameters",
        json!({}),
    )
    .await
}

/// Skips asynchronous events until the reply with `id` arrives.
async fn execute(
    write: &mut OwnedWriteHalf,
    lines: &mut Lines<BufReader<OwnedReadHalf>>,
    id: u32,
    command: &str,
    arguments: Value,
) -> Result<Value> {
    write
        .write_all(
            format!(
                "{}\n",
                json!({"execute": command, "arguments": arguments, "id": id})
            )
            .as_bytes(),
        )
        .await?;
    loop {
        let reply: Value = serde_json::from_str(&lines.next_line().await?.context("QMP closed")?)?;
        if reply["id"] == id {
            ensure!(reply.get("error").is_none(), "QMP error: {reply}");
            return Ok(reply["return"].clone());
        }
    }
}
