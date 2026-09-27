//! The `qemu-system-x86_64` command line and QEMU option escaping.
#[cfg(test)]
mod tests;

use anyhow::{Context, Result};
use std::{fs::File, path::Path, process::Stdio};
use tokio::process::Command;

use crate::{
    network::{NetworkAttachment, socket::SocketAdapter},
    vm::VmDirectory,
};

use super::{
    super::{
        config::Config,
        layout::{
            DiskChains, DiskFiles, ImageFiles, OS_DISK, Runtime, WORKSPACE_DISK, disk_format,
        },
    },
    network,
};

/// Builds the command that starts QEMU on the tops of `disks`, starting the data NIC's adapter.
///
/// # Errors
/// - Paths are not UTF-8, the QEMU log cannot be created, or the adapter fails to start.
pub(super) fn build(
    config: &Config,
    directory: &VmDirectory,
    disks: &DiskChains,
    qmp_socket: &Path,
    guest_agent_socket: &Path,
    attachment: Option<NetworkAttachment>,
    incoming: bool,
) -> Result<(Command, Option<SocketAdapter>)> {
    let runtime = directory.runtime();
    let logs = Runtime::of(directory);
    let seed = ImageFiles::of(directory).seed();
    let files = DiskFiles::of(directory);
    let drive_of = |id: &str, chain: &[String]| -> Result<String> {
        let top = chain.last().expect("disk chains are never empty");
        drive(
            &files.file(top),
            &format!("format={},if=virtio,id={id}", disk_format(top)),
        )
    };
    let mut cmd = Command::new("qemu-system-x86_64");

    cmd.current_dir(runtime.path())
        .kill_on_drop(true)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(File::create(logs.qemu_log())?)
        .args([
            "-machine",
            &config.machine,
            "-cpu",
            &config.cpu,
            "-accel",
            config.accelerator.as_str(),
        ])
        .args([
            "-m",
            &config.memory_mib.to_string(),
            "-smp",
            &config.cpus.to_string(),
        ])
        .args(["-drive", &drive_of(OS_DISK, &disks.os)?])
        .args([
            "-display",
            "none",
            "-monitor",
            "none",
            "-serial",
            &format!("file:{}", logs.serial_log().display()),
            "-qmp",
            &qmp_option(qmp_socket)?,
        ])
        .args([
            "-device",
            "virtio-serial-pci,id=serial0",
            "-chardev",
            &format!(
                "socket,id=qga0,path={}",
                chardev_option(guest_agent_socket)?
            ),
            "-device",
            "virtserialport,bus=serial0.0,chardev=qga0,name=org.qemu.guest_agent.0",
        ]);
    network::configure(&mut cmd);
    let adapter = if let Some(attachment) = attachment {
        let (socket, adapter) = SocketAdapter::start(attachment)?;
        network::socket(&mut cmd, socket);
        Some(adapter)
    } else {
        None
    };

    cmd.args(["-drive", &drive_of(WORKSPACE_DISK, &disks.workspace)?]);

    if seed.exists() {
        cmd.args(["-drive", &drive(&seed, "format=raw,if=virtio,readonly=on")?]);
    }

    if incoming {
        cmd.args(["-incoming", "defer", "-S"]);
    }

    Ok((cmd, adapter))
}

fn qmp_option(socket: &Path) -> Result<String> {
    Ok(format!("unix:{}", chardev_option(socket)?))
}

fn chardev_option(socket: &Path) -> Result<String> {
    Ok(format!("{},server=on,wait=off", option_path(socket)?))
}

fn drive(path: &Path, options: &str) -> Result<String> {
    Ok(format!("file={},{options}", option_path(path)?))
}

/// `,` separates QEMU options, so a literal one in a path must be doubled.
fn option_path(path: &Path) -> Result<String> {
    let text = path.to_str().context("QEMU paths must be UTF-8")?;

    Ok(text.replace(',', ",,"))
}
