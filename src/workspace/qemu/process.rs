use anyhow::{Context, Result, bail, ensure};
use serde_json::{Value, json};
use std::{
    fs::File,
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};
use tempfile::TempDir;
use tokio::{
    process::{Child, Command},
    time::timeout,
};

use crate::network::{NetworkAttachment, socket::SocketAdapter};

use super::{
    OP_TIMEOUT,
    config::Config,
    network,
    qmp::{poll, qmp_request},
    workspace_disk,
};

#[cfg(test)]
#[path = "../../../tests/autogen/qemu_process.rs"]
mod tests;

/// Longest byte length (including the NUL terminator) `sockaddr_un.sun_path` holds on Linux.
const SUN_PATH_LIMIT: usize = 108;

/// A running QEMU child and the socket adapter relaying its data NIC.
pub(super) struct Process {
    pub(super) child: Child,
    network: Option<SocketAdapter>,
    pub(super) stopped: bool,
    qmp_dir: TempDir,
}

impl Process {
    /// Starts QEMU in `work`; with `incoming`, it waits paused for a migration stream.
    pub(super) fn spawn(
        config: &Config,
        work: &RuntimeDirectory,
        incoming: bool,
        attachment: Option<NetworkAttachment>,
    ) -> Result<Self> {
        let qmp_dir = tempfile::Builder::new()
            .prefix("haas-qmp-")
            .tempdir()
            .context("create QMP socket directory")?;
        let qmp_socket = qmp_dir.path().join("qmp.sock");
        let agent_socket = qmp_dir.path().join("qga.sock");
        ensure_socket_path_fits(&qmp_socket)?;
        ensure_socket_path_fits(&agent_socket)?;

        let mut cmd = Command::new("qemu-system-x86_64");

        cmd.current_dir(work.path())
            .kill_on_drop(true)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(File::create(work.path().join("qemu.log"))?)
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
            .args(["-drive", "file=disk.qcow2,format=qcow2,if=virtio"])
            .args([
                "-display",
                "none",
                "-monitor",
                "none",
                "-serial",
                "file:serial.log",
                "-qmp",
                &qmp_option(&qmp_socket)?,
            ])
            .args([
                "-device",
                "virtio-serial-pci,id=serial0",
                "-chardev",
                &format!("socket,id=qga0,path={}", chardev_option(&agent_socket)?),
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

        cmd.args([
            "-drive",
            &format!("file={},format=raw,if=virtio", workspace_disk::FILE),
        ]);

        if work.path().join("seed.img").exists() {
            cmd.args(["-drive", "file=seed.img,format=raw,if=virtio,readonly=on"]);
        }

        if incoming {
            cmd.args(["-incoming", "defer", "-S"]);
        }

        Ok(Self {
            child: cmd.spawn().context("launch qemu-system-x86_64")?,
            network: adapter,
            stopped: false,
            qmp_dir,
        })
    }

    pub(super) fn qmp_socket(&self) -> PathBuf {
        self.qmp_dir.path().join("qmp.sock")
    }

    pub(super) fn agent_socket(&self) -> PathBuf {
        self.qmp_dir.path().join("qga.sock")
    }

    /// Waits for the QMP socket to answer and returns the QEMU version.
    pub(super) async fn wait_for_qmp(&mut self, work: &RuntimeDirectory) -> Result<Value> {
        let socket = self.qmp_socket();
        let log = work.path().join("qemu.log");

        poll(Duration::from_secs(15), "QMP startup timed out", || {
            let exited = self.child.try_wait();
            let (socket, log) = (&socket, &log);

            async move {
                if let Some(status) = exited? {
                    bail!(
                        "QEMU exited {status}: {}",
                        tokio::fs::read_to_string(log).await?
                    );
                }

                let version = timeout(
                    Duration::from_secs(1),
                    qmp_request(socket, "query-version", json!({})),
                )
                .await;

                Ok(version.ok().and_then(Result::ok))
            }
        })
        .await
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

pub(super) struct RuntimeDirectory {
    path: PathBuf,
}

impl RuntimeDirectory {
    pub(super) fn path(&self) -> &Path {
        &self.path
    }

    pub(super) fn create(path: &Path) -> Result<Self> {
        std::fs::create_dir(path)?;

        Ok(Self {
            path: std::fs::canonicalize(path)?,
        })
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

fn qmp_option(socket: &Path) -> Result<String> {
    Ok(format!("unix:{}", chardev_option(socket)?))
}

/// `,` separates chardev options, so a literal one in the path must be doubled.
fn chardev_option(socket: &Path) -> Result<String> {
    let text = socket.to_str().context("socket path must be UTF-8")?;

    Ok(format!("{},server=on,wait=off", text.replace(',', ",,")))
}

pub(super) fn shell_path(path: &Path) -> Result<String> {
    let text = path
        .to_str()
        .context("QEMU migration requires UTF-8 paths")?;

    Ok(format!("'{}'", text.replace('\'', "'\\''")))
}

pub(super) async fn checked(cmd: &mut Command) -> Result<()> {
    let out = timeout(OP_TIMEOUT, cmd.kill_on_drop(true).output())
        .await
        .context("host command timed out")??;
    ensure!(
        out.status.success(),
        "host command failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    Ok(())
}
