use anyhow::{Context, Result, ensure};
use haas::workspace::qemu::Qemu;
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::UnixStream,
};

/// Pin the transfer cap and record the full effective migration configuration.
pub(super) async fn configure(vm: &Qemu) -> Result<Value> {
    let socket = UnixStream::connect(vm.runtime_path().join("qmp.sock")).await?;
    let (read, mut write) = socket.into_split();
    let mut lines = BufReader::new(read).lines();
    lines.next_line().await?.context("QMP greeting missing")?;

    for (id, command, arguments) in [
        (1, "qmp_capabilities", json!({})),
        (
            2,
            "migrate-set-parameters",
            json!({"max-bandwidth": 134217728}),
        ),
        (3, "query-migrate-parameters", json!({})),
    ] {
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
            let reply: Value =
                serde_json::from_str(&lines.next_line().await?.context("QMP closed")?)?;
            if reply["id"] == id {
                ensure!(reply.get("error").is_none(), "QMP error: {reply}");
                if id == 3 {
                    return Ok(reply["return"].clone());
                }
                break;
            }
        }
    }
    unreachable!()
}
