//! The `qemu-system-x86_64` command line and QEMU option escaping.
#[cfg(test)]
mod tests;

use anyhow::{Context, Result};
use std::{
    fs::File,
    path::{Path, PathBuf},
    process::Stdio,
};
use tokio::process::Command;

use crate::workspace::{
    capabilities::{CapabilityHandles, CapabilityProvider, Lives, ResumeFrom},
    channel::{Connection, VsockDevice},
};

use super::{
    super::config::{Config, SERIAL_SLOT},
    Sockets,
    layout::{Logs, Runtime},
    ram::GuestRam,
};

/// One of the guest's writable virtio disks: QEMU's drive `id` on the file `path`, in QEMU's
/// `format`.
pub(in super::super) struct Drive {
    pub(in super::super) id: &'static str,
    pub(in super::super) path: PathBuf,
    pub(in super::super) format: &'static str,
}

impl Drive {
    /// The `-drive` option for this disk.
    ///
    /// # Errors
    /// - The path is not UTF-8.
    fn option(&self) -> Result<String> {
        drive(
            &self.path,
            &format!("format={},if=virtio,id={}", self.format, self.id),
        )
    }
}

/// The files QEMU runs the guest's disks on: the OS and workspace drives, and the read-only
/// cloud-init seed when the VM has one.
pub(in super::super) struct Drives {
    pub(in super::super) os: Drive,
    pub(in super::super) workspace: Drive,
    pub(in super::super) seed: Option<PathBuf>,
}

/// Builds the command that starts QEMU on `drives` with `ram` as the guest's RAM,
/// with its QMP and guest agent sockets in `sockets`, the guest channels' `vsock` device, and
/// the devices of the capabilities `config` selects, launching them from `capability_provider` bound to `capability_handles`
/// and declaring their guest channels on `channels`.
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
    drives: &Drives,
    ram: &GuestRam,
    sockets: &Sockets,
    vsock: &VsockDevice,
    channels: &Connection,
    capability_provider: &CapabilityProvider,
    capability_handles: &CapabilityHandles,
    incoming: bool,
    log: u64,
) -> Result<(Command, Lives)> {
    let logs = Logs::of(directory);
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
    cmd.args(["-drive", &drives.os.option()?])
        .args([
            "-display",
            "none",
            "-monitor",
            "none",
            "-serial",
            &format!("file:{}", logs.serial(log).display()),
            "-qmp",
            &qmp_option(sockets.qmp())?,
        ])
        .args([
            "-device",
            &format!("virtio-serial-pci,id=serial0,addr={SERIAL_SLOT:#x}"),
            "-chardev",
            &format!("socket,id=qga0,path={}", chardev_option(sockets.qga())?),
            "-device",
            "virtserialport,bus=serial0.0,chardev=qga0,name=org.qemu.qga.0",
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
        channels,
    )?;

    cmd.args(vsock.qemu_arguments());
    cmd.args(["-drive", &drives.workspace.option()?]);

    if let Some(seed) = &drives.seed {
        cmd.args(["-drive", &drive(seed, "format=raw,if=virtio,readonly=on")?]);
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
