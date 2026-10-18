//! The `qemu-system-x86_64` command line and QEMU option escaping.
#[cfg(test)]
mod tests;

use anyhow::{Context, Result};
use std::{fs::File, path::Path, process::Stdio};
use tokio::process::Command;

use crate::capabilities::{
    CapabilityHandles, CapabilityProvider, CapabilityStates, Lives, ResumeFrom,
};

use super::{
    super::{
        config::{Config, SERIAL_SLOT},
        layout::{
            DiskChains, DiskFiles, ImageFiles, OS_DISK, Runtime, WORKSPACE_DISK, disk_format,
        },
    },
    Sockets,
};

/// Builds the command that starts QEMU on the tops of `disks`, with its QMP and guest agent
/// sockets in `sockets`, the guest channel's network from `channel`, and the devices of the
/// capabilities `config` selects, launching them from `capability_provider` bound to `capability_handles`
/// and given `capability_states`, which a restore's first resume gives back to them. With
/// `incoming`, QEMU waits paused for incoming migration. Their devices come after
/// the channel's card and before the disks, so their fixed slots stay free.
///
/// # Errors
/// - Paths are not UTF-8, the QEMU log cannot be created, or a capability fails to launch.
#[expect(
    clippy::too_many_arguments,
    reason = "Each service is passed on its own"
)]
pub(super) fn build(
    config: &Config,
    directory: &Path,
    disks: &DiskChains,
    sockets: &Sockets,
    channel: &[String],
    capability_provider: &CapabilityProvider,
    capability_handles: &CapabilityHandles,
    capability_states: CapabilityStates,
    incoming: bool,
) -> Result<(Command, Lives)> {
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

    cmd.current_dir(logs.path())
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
            &config.resources.memory_mib.to_string(),
            "-smp",
            &config.resources.cpus.to_string(),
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
    cmd.args(channel);
    let first_resume = match incoming {
        true => ResumeFrom::Restore,
        false => ResumeFrom::Boot,
    };
    let lives = config.capabilities.launch(
        capability_provider,
        capability_handles,
        capability_states,
        first_resume,
        &mut cmd,
    )?;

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
