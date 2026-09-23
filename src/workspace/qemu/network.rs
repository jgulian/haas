use std::os::fd::{AsRawFd, OwnedFd};

use anyhow::{Context, Result};
use serde_json::json;
use tokio::process::Command;

use super::qmp::Qmp;

/// QEMU binds the SSH forward itself (port 0), so no other process can take the port first.
pub(super) fn configure(command: &mut Command) {
    command.args([
        "-netdev",
        "user,id=net0,hostfwd=tcp:127.0.0.1:0-:22",
        "-device",
        "virtio-net-pci,netdev=net0",
    ]);
}

/// The host port QEMU bound for guest SSH. QMP has no structured query for user-mode
/// forwards, so this reads the `info usernet` table.
pub(super) async fn ssh_port(qmp: &Qmp) -> Result<u16> {
    let table = qmp
        .execute(
            "human-monitor-command",
            json!({ "command-line": "info usernet" }),
        )
        .await?;

    forwarded_ssh_port(table.as_str().context("info usernet returned no text")?)
}

pub(super) fn forwarded_ssh_port(table: &str) -> Result<u16> {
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

pub(super) fn socket(command: &mut Command, socket: OwnedFd) {
    command.args([
        "-netdev",
        &format!("socket,id=data,fd={}", socket.as_raw_fd()),
        "-device",
        "virtio-net-pci,netdev=data",
    ]);

    // Only the child clears CLOEXEC; other concurrent spawns cannot inherit this FD.
    unsafe {
        command.pre_exec(move || {
            rustix::io::fcntl_setfd(&socket, rustix::io::FdFlags::empty()).map_err(Into::into)
        });
    }
}
