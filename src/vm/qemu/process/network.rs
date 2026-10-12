use std::os::fd::{AsRawFd, OwnedFd};

use tokio::process::Command;

use super::super::config::DATA_NIC;

/// Attaches the data network, `eth1`, to the relay at the other end of `socket`.
pub(super) fn socket(command: &mut Command, socket: OwnedFd) {
    command.args([
        "-netdev",
        &format!("socket,id=data,fd={}", socket.as_raw_fd()),
        "-device",
        &DATA_NIC.device("data"),
    ]);

    // Only the child clears CLOEXEC; other concurrent spawns cannot inherit this FD.
    unsafe {
        command.pre_exec(move || {
            rustix::io::fcntl_setfd(&socket, rustix::io::FdFlags::empty()).map_err(Into::into)
        });
    }
}
