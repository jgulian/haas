//! The `qemu-system-x86_64` command line and QEMU option escaping.
#[cfg(test)]
mod tests;

use anyhow::{Context, Result};
use std::{fs::File, path::Path, process::Stdio};
use tokio::process::Command;

use crate::workspace::{
    capabilities::{CapabilityHandles, CapabilityProvider, Lives, ResumeFrom},
    vm::channel::VsockDevice,
};

use super::{
    super::{
        config::{Config, SERIAL_SLOT},
        layout::{
            DiskChains, DiskFiles, ImageFiles, Logs, OS_DISK, Runtime, WORKSPACE_DISK, disk_format,
        },
        memory::GuestRam,
    },
    Sockets,
};

/// Builds the command that starts QEMU on the tops of `disks` with `ram` as the guest's RAM,
/// with its QMP and guest agent sockets in `sockets`, the guest channels' `vsock` device, and
/// the devices of the capabilities `config` selects, launching them from `capability_provider` bound to `capability_handles`.
/// With `incoming`, QEMU waits paused for incoming migration. Their devices come after
/// the guest agent's controller and before the disks, so their fixed slots stay free. The vsock device
/// comes after them, so QEMU gives it the first free slot, the same on every launch. QEMU writes its
/// stderr and the guest's serial console to the logs numbered `log`.
///
/// # Errors
/// - Paths are not UTF-8, the QEMU log cannot be created, the RAM's file descriptor can't be
///   copied, or a capability fails to launch.
#[expect(
    clippy::too_many_arguments,
    reason = "Each service is passed on its own"
)]
pub(super) fn build(
    config: &Config,
    directory: &Path,
    disks: &DiskChains,
    ram: &GuestRam,
    sockets: &Sockets,
    vsock: &VsockDevice,
    capability_provider: &CapabilityProvider,
    capability_handles: &CapabilityHandles,
    incoming: bool,
    log: u64,
) -> Result<(Command, Lives)> {
    let logs = Logs::of(directory);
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

    cmd.current_dir(Runtime::of(directory).path())
        .kill_on_drop(true)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(File::create(logs.qemu(log))?)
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
            &config.resources.memory_mib.to_string(),
            "-smp",
            &config.resources.cpus.to_string(),
        ]);
    ram.add_to(&mut cmd)?;
    cmd.args(["-drive", &drive_of(OS_DISK, &disks.os)?])
        .args([
            "-display",
            "none",
            "-monitor",
            "none",
            "-serial",
            &format!("file:{}", logs.serial(log).display()),
            "-qmp",
            &qmp_option(&sockets.qmp())?,
        ])
        .args([
            "-device",
            &format!("virtio-serial-pci,id=serial0,addr={SERIAL_SLOT:#x}"),
            "-chardev",
            &format!(
                "socket,id=qga0,path={}",
                chardev_option(&sockets.guest_agent())?
            ),
            "-device",
            "virtserialport,bus=serial0.0,chardev=qga0,name=org.qemu.guest_agent.0",
        ]);
    let first_resume = match incoming {
        true => ResumeFrom::Restore,
        false => ResumeFrom::Boot,
    };
    let lives = config.capabilities.launch(
        capability_provider,
        capability_handles,
        first_resume,
        &mut cmd,
    )?;

    cmd.args(vsock.qemu_arguments());
    cmd.args(["-drive", &drive_of(WORKSPACE_DISK, &disks.workspace)?]);

    if seed.exists() {
        cmd.args(["-drive", &drive(&seed, "format=raw,if=virtio,readonly=on")?]);
    }

    if incoming {
        cmd.args(["-incoming", "defer", "-S"]);
    }

    Ok((cmd, lives))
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
