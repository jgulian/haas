//! The QEMU child process and the command line that starts it.
//!
//! Starts QEMU and owns what must live as long as it does, including the host cgroup that
//! measures it and what its capabilities' launch started; talking to the running process
//! belongs to [`super::control`].
mod cgroup;
mod command;
#[cfg(test)]
mod tests;

use anyhow::{Context, Result, ensure};
use std::{
    path::{Path, PathBuf},
    time::Duration,
};
use tempfile::TempDir;
use tokio::process::Child;

use crate::{
    database::Usage,
    workspace::{
        capabilities::{CapabilityHandles, CapabilityProvider, Lives},
        vm::channel::VsockDevice,
    },
};

use self::cgroup::Cgroup;
use super::{
    config::Config,
    layout::{DiskChains, Logs},
    memory::GuestRam,
};

/// Longest byte length (including the NUL terminator) `sockaddr_un.sun_path` holds on Linux.
const SUN_PATH_LIMIT: usize = 108;

/// The temporary directory holding a QEMU process's QMP and guest agent sockets, kept short so
/// their paths fit in a Unix socket address wherever the VM directory is. Removed when dropped.
pub(super) struct Sockets {
    directory: TempDir,
}

impl Sockets {
    /// # Errors
    /// - The directory cannot be created, or a socket path exceeds the Unix socket limit.
    fn create() -> Result<Self> {
        let sockets = Self {
            directory: tempfile::Builder::new()
                .prefix("haas-qmp-")
                .tempdir()
                .context("create QMP socket directory")?,
        };
        ensure_socket_path_fits(&sockets.qmp())?;
        ensure_socket_path_fits(&sockets.guest_agent())?;

        Ok(sockets)
    }

    pub(super) fn qmp(&self) -> PathBuf {
        self.directory.path().join("qmp.sock")
    }

    pub(super) fn guest_agent(&self) -> PathBuf {
        self.directory.path().join("qga.sock")
    }
}

/// A running QEMU child, the disk chains whose tops it writes, the guest RAM it maps, and what
/// its capabilities' launch started.
///
/// Owns the child (killed on drop), the cgroup it runs in, its control sockets, the guest's
/// RAM, and its capabilities' live state.
///
/// # Assumptions
/// - `disks` always names the chains QEMU is currently writing to.
pub(super) struct Process {
    pub(super) child: Child,
    pub(super) disks: DiskChains,
    pub(super) ram: GuestRam,
    /// Empty once closed.
    pub(super) lives: Lives,
    cgroup: Cgroup,
    pub(super) sockets: Sockets,
    /// QEMU's stderr, in the VM directory's logs.
    pub(super) log: PathBuf,
}

impl Process {
    /// Starts QEMU on the tops of `disks` with `ram` as the guest's RAM, with the guest
    /// channels' `vsock` device and the capabilities `config` selects launched from
    /// `capability_provider` and bound to `capability_handles`; with `incoming`, it waits
    /// paused for migration. Its logs take the
    /// next number in the VM directory's logs.
    ///
    /// # Errors
    /// - The socket directory cannot be created, or its paths exceed the Unix socket limit.
    /// - The logs can't be listed, paths are not UTF-8, the log file cannot be created, a
    ///   capability fails to launch, the RAM's file descriptor can't be copied, or QEMU cannot
    ///   be spawned.
    /// - QEMU's cgroup can't be created; QEMU is killed.
    #[expect(
        clippy::too_many_arguments,
        reason = "Each service is passed on its own"
    )]
    pub(super) fn spawn(
        config: &Config,
        directory: &Path,
        disks: DiskChains,
        ram: GuestRam,
        vsock: &VsockDevice,
        incoming: bool,
        capability_provider: &CapabilityProvider,
        capability_handles: &CapabilityHandles,
    ) -> Result<Self> {
        let sockets = Sockets::create()?;
        let logs = Logs::of(directory);
        let number = logs.next_number()?;
        let (mut cmd, lives) = command::build(
            config,
            directory,
            &disks,
            &ram,
            &sockets,
            vsock,
            capability_provider,
            capability_handles,
            incoming,
            number,
        )?;

        let child = cmd.spawn().context("launch qemu-system-x86_64")?;
        let cgroup = Cgroup::create(
            child
                .id()
                .expect("A child that was never waited on has a PID"),
        )?;

        Ok(Self {
            child,
            disks,
            ram,
            lives,
            cgroup,
            sockets,
            log: logs.qemu(number),
        })
    }

    /// What QEMU has used so far: its cgroup's CPU and stall times, and its peak resident
    /// memory from `/proc`.
    ///
    /// # Errors
    /// - A cgroup or `/proc` file can't be read or parsed.
    pub(super) fn usage(&self) -> Result<Usage> {
        let pid = self.child.id().expect("A running QEMU has a PID");
        let status = std::fs::read_to_string(format!("/proc/{pid}/status"))
            .context("Read QEMU's process status")?;
        let peak_kib: u64 = status
            .lines()
            .find_map(|line| line.strip_prefix("VmHWM:"))
            .and_then(|value| value.trim().strip_suffix(" kB"))
            .context("QEMU's status has no VmHWM")?
            .trim()
            .parse()?;
        let millis = |time: Duration| time.as_millis() as u64;

        Ok(Usage {
            cpu_ms: millis(self.cgroup.cpu()?),
            cpu_stall_ms: millis(self.cgroup.stall("cpu")?),
            memory_stall_ms: millis(self.cgroup.stall("memory")?),
            io_stall_ms: millis(self.cgroup.stall("io")?),
            memory_peak_bytes: peak_kib * 1024,
        })
    }

    /// Closes the capabilities, then kills and reaps QEMU and removes its cgroup. They close
    /// while QEMU still runs, since killing QEMU resets the relay adapter's socket, which its
    /// task would report as a failure. A QEMU that already exited on its own is logged with how
    /// it exited, such as a signal from a crash, since nothing else records it.
    ///
    /// # Errors
    /// - A capability fails to close, QEMU can't be killed, or its cgroup can't be removed.
    ///   QEMU is killed even when a capability failed.
    pub(super) async fn terminate(&mut self) -> Result<()> {
        let closed = std::mem::take(&mut self.lives).close().await;
        match self.child.try_wait().context("check QEMU")? {
            Some(status) => tracing::error!(
                "QEMU had already exited {status}; its log is {}",
                self.log.display()
            ),
            None => self.child.kill().await.context("kill QEMU")?,
        }
        self.cgroup.remove()?;

        closed
    }
}

fn ensure_socket_path_fits(path: &Path) -> Result<()> {
    let len = path.as_os_str().len() + 1;
    ensure!(
        len <= SUN_PATH_LIMIT,
        "socket path too long for a unix socket ({len} bytes, limit {SUN_PATH_LIMIT}): {}",
        path.display()
    );

    Ok(())
}
