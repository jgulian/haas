//! The qemu-system-x86_64 command line, escaping its options, and the file descriptors the child
//! inherits.

use std::{
    fs::File,
    os::fd::{AsRawFd, OwnedFd, RawFd},
    path::Path,
    process::Stdio,
};

use rustix::io::{FdFlags, fcntl_setfd};
use tokio::process::{Child, Command};

use super::{
    disk::Disk,
    files::{Logs, VmFiles},
    ram::GuestRam,
    specification::QemuSpecification,
};
use crate::domain::HaasDomainFault;

/// The QEMU command line, and the fds the child inherits.
///
/// Note: It adds `-no-shutdown`, so a guest power-off is an event, not an exit.
pub(super) struct QemuCommand {
    args: Vec<String>,
    fds: FdTable,
    logs: Logs,
}

impl QemuCommand {
    pub(super) fn boot(
        spec: &QemuSpecification,
        disks: &[Disk; 2],
        seed: &Path,
        ram: &GuestRam,
        cid: u32,
        qmp_end: OwnedFd,
        shell_end: OwnedFd,
        files: &mut VmFiles,
    ) -> QemuCommand {
        let logs = files.logs();
        let mut fds = FdTable { fds: Vec::new() };
        let mut args: Vec<String> = [
            "-machine",
            &spec.machine,
            "-accel",
            &spec.accelerator,
            "-cpu",
            &spec.cpu,
            "-m",
            &spec.resources.memory_mib.to_string(),
            "-smp",
            &spec.resources.cpus.to_string(),
        ]
        .map(String::from)
        .into();
        args.extend(ram.backend(&mut fds));
        for disk in disks {
            args.push("-drive".into());
            args.push(format!(
                "file={},format={},if=virtio,id={}",
                option_path(&files.path(&disk.live)),
                disk.role.format(),
                disk.role.id(),
            ));
        }
        args.push("-drive".into());
        args.push(format!(
            "file={},format=raw,if=virtio,readonly=on",
            option_path(seed)
        ));

        let qmp = fds.add(qmp_end);
        let shell = fds.add(shell_end);
        args.extend(
            [
                "-chardev",
                &format!("socket,id=qmp,fd={qmp}"),
                "-mon",
                "chardev=qmp,mode=control",
                "-device",
                "virtio-serial-pci",
                "-chardev",
                &format!("socket,id=shell,fd={shell}"),
                "-device",
                "virtconsole,chardev=shell",
                "-device",
                &format!("vhost-vsock-pci,guest-cid={cid}"),
                "-chardev",
                &format!("file,id=console,path={}", option_path(&logs.console)),
                "-serial",
                "chardev:console",
                "-display",
                "none",
                "-monitor",
                "none",
                "-no-shutdown",
            ]
            .map(String::from),
        );

        QemuCommand { args, fds, logs }
    }

    /// Adds `-incoming defer -S`.
    pub(super) fn restore(
        spec: &QemuSpecification,
        disks: &[Disk; 2],
        seed: &Path,
        ram: &GuestRam,
        cid: u32,
        qmp_end: OwnedFd,
        shell_end: OwnedFd,
        files: &mut VmFiles,
    ) -> QemuCommand {
        let mut command = QemuCommand::boot(spec, disks, seed, ram, cid, qmp_end, shell_end, files);
        command
            .args
            .extend(["-incoming", "defer", "-S"].map(String::from));

        command
    }

    pub(super) fn spawn(self) -> Result<Child, HaasDomainFault> {
        let stderr = File::create(&self.logs.qemu).map_err(|error| HaasDomainFault::Files {
            path: self.logs.qemu.clone(),
            error,
        })?;
        let mut command = Command::new("qemu-system-x86_64");
        command
            .args(&self.args)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(stderr)
            .kill_on_drop(true);

        let fds = self.fds;
        // SAFETY: between fork and exec the child only calls fcntl, which is async-signal-safe.
        unsafe {
            command.pre_exec(move || fds.inherit());
        }

        command.spawn().map_err(HaasDomainFault::Spawn)
    }
}

/// `path` as a QEMU option value. QEMU splits options on `,`, so a literal one is doubled.
fn option_path(path: &Path) -> String {
    path.to_str()
        .expect("VM and image paths are UTF-8")
        .replace(',', ",,")
}

/// The fds a child inherits, each under the number it has here.
pub(super) struct FdTable {
    fds: Vec<OwnedFd>,
}

impl FdTable {
    /// Keeps `fd` until the spawn, and returns the number the child gets it under.
    pub(super) fn add(&mut self, fd: OwnedFd) -> RawFd {
        let number = fd.as_raw_fd();
        self.fds.push(fd);

        number
    }

    /// Clears close-on-exec in the child, so only the child inherits them.
    fn inherit(&self) -> std::io::Result<()> {
        for fd in &self.fds {
            fcntl_setfd(fd, FdFlags::empty())?;
        }

        Ok(())
    }
}
