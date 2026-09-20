use tokio::process::Command;

pub(super) fn configure(command: &mut Command, ssh_port: u16) {
    command.args([
        "-netdev",
        &format!("user,id=net0,hostfwd=tcp:127.0.0.1:{ssh_port}-:22"),
        "-device",
        "virtio-net-pci,netdev=net0",
    ]);
}

pub(super) fn socket(command: &mut Command, socket: std::os::fd::OwnedFd) {
    use std::os::fd::AsRawFd;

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
