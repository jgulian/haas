//! The qemu-system-x86_64 command line, escaping its options, and the file
//! descriptors the child inherits.

use std::fs::File;
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::path::{Path, PathBuf};
use std::process::Stdio;

use rustix::io::{FdFlags, fcntl_setfd};
use tokio::process::{Child, Command};

use super::ram::GuestRam;
use super::specification::QemuSpecification;
use domain::network::{GUEST_MAC, GuestNetwork, TAP};
use domain::{Fault, IMAGE_KERNEL};

const NODE: &str = "disk";

const FORMAT: &str = "raw";

/// The file in the VM's directory QEMU's stderr goes to.
pub(super) const QEMU_LOG: &str = "qemu.log";

/// The file in the VM's directory the guest's serial port goes to, where its
/// kernel and init write.
pub(super) const CONSOLE_LOG: &str = "console.log";

/// What the image's kernel is told: its messages go to the serial port, which
/// is [`CONSOLE_LOG`], and to the virtio console, which being the last is also
/// `/dev/console`, where the image's init starts the shell, and its root is
/// the disk.
const BOOT_ARGS: &str = "console=ttyS0 console=hvc0 root=/dev/vda rw";

/// The QEMU command line, and the fds the child inherits.
///
/// Note: It adds `-no-shutdown`, so a guest power-off is an event, not an exit.
pub(super) struct QemuCommand {
    args: Vec<String>,
    fds: FdTable,
    qemu_log: PathBuf,
}

impl QemuCommand {
    /// Boots the kernel of the specification's image with [`BOOT_ARGS`], on
    /// `disk` as its root.
    pub(super) fn boot(
        spec: &QemuSpecification,
        disk: &Path,
        ram: &GuestRam,
        cid: u32,
        qmp_end: OwnedFd,
        shell_end: OwnedFd,
        directory: &Path,
    ) -> QemuCommand {
        let console_log = directory.join(CONSOLE_LOG);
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
        args.extend([
            "-kernel".into(),
            spec.image
                .join(IMAGE_KERNEL)
                .to_str()
                .expect("VM and image paths are UTF-8")
                .to_owned(),
            "-append".into(),
            BOOT_ARGS.into(),
        ]);
        args.push("-drive".into());
        args.push(format!(
            "file={},format={FORMAT},if=virtio,id={NODE}",
            option_path(disk),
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
                &format!("file,id=console,path={}", option_path(&console_log)),
                "-serial",
                "chardev:console",
                "-display",
                "none",
                "-monitor",
                "none",
                // Naming a card also keeps QEMU from adding its own on its user-mode network,
                // which reaches the internet and the host's loopback.
                "-netdev",
                &format!("tap,id=network,ifname={TAP},script=no,downscript=no"),
                // With no ROM, the guest doesn't boot from the card.
                "-device",
                &format!("virtio-net-pci,netdev=network,mac={GUEST_MAC},romfile="),
                "-no-shutdown",
            ]
            .map(String::from),
        );

        QemuCommand {
            args,
            fds,
            qemu_log: directory.join(QEMU_LOG),
        }
    }

    /// Adds `-incoming defer -S`.
    pub(super) fn restore(
        spec: &QemuSpecification,
        disk: &Path,
        ram: &GuestRam,
        cid: u32,
        qmp_end: OwnedFd,
        shell_end: OwnedFd,
        directory: &Path,
    ) -> QemuCommand {
        let mut command = QemuCommand::boot(spec, disk, ram, cid, qmp_end, shell_end, directory);
        command
            .args
            .extend(["-incoming", "defer", "-S"].map(String::from));

        command
    }

    /// Starts QEMU inside `network`'s namespace, where it opens the TAP.
    pub(super) fn spawn(self, network: &GuestNetwork) -> Result<Child, Fault> {
        let stderr = File::create(&self.qemu_log)
            .map_err(|_| Fault::Domain("qemu-system-x86_64: Making the log failed"))?;
        let mut command = Command::new("qemu-system-x86_64");
        command
            .args(&self.args)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(stderr)
            .kill_on_drop(true);

        let fds = self.fds;
        // SAFETY: between fork and exec the child only calls fcntl, which is
        // async-signal-safe.
        unsafe {
            command.pre_exec(move || fds.inherit());
        }
        network.start_inside(&mut command);

        command
            .spawn()
            .map_err(|_| Fault::Domain("qemu-system-x86_64: Spawning failed"))
    }
}

/// `path` as a QEMU option value. QEMU splits options on `,`, so a literal one
/// is doubled.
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
    /// Keeps `fd` until the spawn, and returns the number the child gets it
    /// under.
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
