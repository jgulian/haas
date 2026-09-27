//! The QEMU child process and the command line that starts it.
//!
//! Starts QEMU and owns what must live as long as it does; talking to the running
//! process belongs to [`super::control`].
mod command;
mod network;
#[cfg(test)]
mod tests;

use anyhow::{Context, Result, ensure};
use std::path::{Path, PathBuf};
use tempfile::TempDir;
use tokio::process::Child;

use crate::{
    network::{NetworkAttachment, socket::SocketAdapter},
    vm::VmDirectory,
};

use super::{config::Config, layout::DiskChains};

/// Longest byte length (including the NUL terminator) `sockaddr_un.sun_path` holds on Linux.
const SUN_PATH_LIMIT: usize = 108;

/// A running QEMU child, the disk chains whose tops it writes, and its data NIC's adapter.
///
/// Owns the child (killed on drop), the temporary directory holding its QMP and guest
/// agent sockets, and the relay network adapter.
///
/// # Assumptions
/// - `disks` always names the chains QEMU is currently writing to.
/// - `stopped` is true whenever CPUs may be stopped or filesystems frozen.
pub(super) struct Process {
    pub(super) child: Child,
    pub(super) disks: DiskChains,
    network: Option<SocketAdapter>,
    pub(super) stopped: bool,
    qmp_dir: TempDir,
}

impl Process {
    /// Starts QEMU on the tops of `disks`; with `incoming`, it waits paused for migration.
    ///
    /// # Errors
    /// - The socket directory cannot be created, or its paths exceed the Unix socket limit.
    /// - Paths are not UTF-8, the log file cannot be created, the relay adapter fails to
    ///   start, or QEMU cannot be spawned.
    pub(super) fn spawn(
        config: &Config,
        directory: &VmDirectory,
        disks: DiskChains,
        incoming: bool,
        attachment: Option<NetworkAttachment>,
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

        Ok(Self {
            child: cmd.spawn().context("launch qemu-system-x86_64")?,
            disks,
            network: adapter,
            stopped: false,
            qmp_dir,
        })
    }

    pub(super) fn qmp_socket(&self) -> PathBuf {
        self.qmp_dir.path().join("qmp.sock")
    }

    pub(super) fn guest_agent_socket(&self) -> PathBuf {
        self.qmp_dir.path().join("qga.sock")
    }

    pub(super) async fn terminate(&mut self) -> Result<()> {
        self.child.kill().await.context("kill QEMU")?;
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
