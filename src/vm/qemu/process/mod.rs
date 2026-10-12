//! The QEMU child process and the command line that starts it.
//!
//! Starts QEMU and owns what must live as long as it does, including the host cgroup that
//! measures it; talking to the running process belongs to [`super::control`].
mod cgroup;
mod command;
mod network;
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
    network::{NetworkAttachment, socket::SocketAdapter},
    vm::Usage,
};

use self::cgroup::Cgroup;
use super::{config::Config, layout::DiskChains};

/// Longest byte length (including the NUL terminator) `sockaddr_un.sun_path` holds on Linux.
const SUN_PATH_LIMIT: usize = 108;

/// A running QEMU child, the disk chains whose tops it writes, and its data NIC's adapter.
///
/// Owns the child (killed on drop), the cgroup it runs in, the temporary directory holding its
/// QMP and guest agent sockets, and the relay network adapter.
///
/// # Assumptions
/// - `disks` always names the chains QEMU is currently writing to.
/// - `stopped` is true whenever CPUs may be stopped or filesystems frozen.
pub(super) struct Process {
    pub(super) child: Child,
    pub(super) disks: DiskChains,
    /// `None` once closed.
    network: Option<SocketAdapter>,
    pub(super) stopped: bool,
    cgroup: Cgroup,
    qmp_dir: TempDir,
}

impl Process {
    /// Starts QEMU on the tops of `disks`; with `incoming`, it waits paused for migration.
    ///
    /// # Errors
    /// - The socket directory cannot be created, or its paths exceed the Unix socket limit.
    /// - Paths are not UTF-8, the log file cannot be created, the relay adapter fails to
    ///   start, or QEMU cannot be spawned.
    /// - QEMU's cgroup can't be created; QEMU is killed.
    pub(super) fn spawn(
        config: &Config,
        directory: &Path,
        disks: DiskChains,
        incoming: bool,
        attachment: NetworkAttachment,
    ) -> Result<Self> {
        let qmp_dir = tempfile::Builder::new()
            .prefix("haas-qmp-")
            .tempdir()
            .context("create QMP socket directory")?;
        let qmp_socket = qmp_dir.path().join("qmp.sock");
        let guest_agent_socket = qmp_dir.path().join("qga.sock");
        ensure_socket_path_fits(&qmp_socket)?;
        ensure_socket_path_fits(&guest_agent_socket)?;

        let (mut cmd, adapter) = command::build(
            config,
            directory,
            &disks,
            &qmp_socket,
            &guest_agent_socket,
            attachment,
            incoming,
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
            network: Some(adapter),
            stopped: false,
            cgroup,
            qmp_dir,
        })
    }

    pub(super) fn qmp_socket(&self) -> PathBuf {
        self.qmp_dir.path().join("qmp.sock")
    }

    pub(super) fn guest_agent_socket(&self) -> PathBuf {
        self.qmp_dir.path().join("qga.sock")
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

    pub(super) async fn terminate(&mut self) -> Result<()> {
        self.child.kill().await.context("kill QEMU")?;
        self.cgroup.remove()?;
        self.close_network().await
    }

    pub(super) async fn close_network(&mut self) -> Result<()> {
        if let Some(adapter) = self.network.take() {
            adapter.close().await?;
        }

        Ok(())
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
