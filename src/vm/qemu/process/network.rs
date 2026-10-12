use std::os::fd::{AsRawFd, OwnedFd};

use tokio::process::Command;

/// QEMU's own network, which only carries SSH from the host: `restrict=on` cuts the guest off
/// from the internet and the host's services, and IPv6 is off. QEMU binds the SSH forward
/// itself (port 0), so no other process can take the port first.
pub(super) fn configure(command: &mut Command) {
    command.args([
        "-netdev",
        "user,id=net0,restrict=on,ipv6=off,hostfwd=tcp:127.0.0.1:0-:22",
        "-device",
        "virtio-net-pci,netdev=net0",
    ]);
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
