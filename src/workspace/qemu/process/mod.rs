//! The QEMU child process and the command line that starts it.
//!
//! Starts QEMU and owns what must live as long as it does, including the host cgroup that
//! measures it and what its capabilities' launch started; talking to the running process
//! belongs to [`qmp`], [`qga`] and [`guest`].
//!
//! One running QEMU process and the control channels into it: launching it, the primitives
//! saves are built from, and stopping it. Saves themselves live in [`super::checkpoint`].
//!
//! Clients for the channels into a running VM, one per channel.
//!
//! Each client wraps one protocol and treats every reply as untrusted. None of them track VM
//! state; [`Process`] and [`super::checkpoint`] decide when they may be used. [`guest`]
//! runs commands on the `exec` guest channel, which [`crate::workspace::channel`] carries.
mod cgroup;
mod command;
pub(super) mod guest;
pub(super) mod layout;
pub(super) mod qga;
pub(super) mod qmp;
pub(super) mod ram;
#[cfg(test)]
mod tests;

use anyhow::{Context, Result, anyhow, bail, ensure};
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tempfile::TempDir;
use tokio::{process::Child, time::timeout};
use tracing::{Instrument, info_span, instrument};

use crate::{
    database::Usage,
    workspace::{
        capabilities::{CapabilityHandles, CapabilityProvider, Lives},
        channel::{ChannelPositions, Connection, VsockDevice},
    },
};

pub(super) use self::command::{Drive, Drives};
use self::{
    cgroup::Cgroup,
    guest::{EXEC, Guest},
    layout::Logs,
    qga::Qga,
    qmp::{Qmp, qmp_request},
    ram::GuestRam,
};
use super::{
    config::Config,
    host::{QMP_PROBE_TIMEOUT, QMP_STARTUP_TIMEOUT, poll},
};

/// Longest byte length (including the NUL terminator) `sockaddr_un.sun_path` holds on Linux.
const SUN_PATH_LIMIT: usize = 108;

/// The temporary directory holding a QEMU process's QMP and guest agent sockets, kept short so
/// their paths fit in a Unix socket address wherever the VM directory is. Removed once both
/// [`Qmp`] and [`Qga`], which share it, are dropped.
struct Sockets {
    qmp: PathBuf,
    qga: PathBuf,
    /// Holds the directory `qmp` and `qga` are in until this is dropped.
    _directory: TempDir,
}

impl Sockets {
    /// # Errors
    /// - The directory cannot be created, or a socket path exceeds the Unix socket limit.
    fn create() -> Result<Self> {
        let directory = tempfile::Builder::new()
            .prefix("haas-qmp-")
            .tempdir()
            .context("create QMP socket directory")?;
        let sockets = Self {
            qmp: directory.path().join("qmp.sock"),
            qga: directory.path().join("qga.sock"),
            _directory: directory,
        };
        ensure_socket_path_fits(&sockets.qmp)?;
        ensure_socket_path_fits(&sockets.qga)?;

        Ok(sockets)
    }

    fn qmp(&self) -> &Path {
        &self.qmp
    }

    fn qga(&self) -> &Path {
        &self.qga
    }
}

/// A running QEMU child, the guest RAM it maps, and what its capabilities' launch started.
///
/// Owns the child (killed on drop), the cgroup it runs in, the guest's RAM, and its
/// capabilities' live state.
///
/// The running VM behind a `Qemu` handle: the QEMU child, the clients for its QMP and guest
/// agent channels, its guest channels, and what every save of it records.
pub(super) struct Process {
    child: Child,
    pub(super) ram: GuestRam,
    /// Empty once closed.
    pub(super) lives: Lives,
    cgroup: Cgroup,
    /// QEMU's stderr, in the VM directory's logs.
    log: PathBuf,
    pub(super) qmp: Qmp,
    pub(super) qga: Qga,
    pub(super) channels: Connection,
    pub(super) config: Config,
    /// The running QEMU's version, which a restore must match.
    pub(super) version: Value,
    pub(super) directory: PathBuf,
    /// Part of the name of every disk file this VM creates.
    pub(super) token: i64,
    pub(super) platform: String,
}

impl Process {
    /// Starts QEMU on `drives` with `ram` as the guest's RAM, with the capabilities `config`
    /// selects launched from `capability_provider`, and waits until QMP answers. Returns the
    /// process and its guest, reached through the `exec` guest channel on the CID a new
    /// [`VsockDevice`] draws.
    ///
    /// With `restore_version`, QEMU waits paused for incoming migration instead of booting.
    /// Its guest channels start from `channels`.
    ///
    /// Starts QEMU on `drives` with `ram` as the guest's RAM, with the guest
    /// channels' `vsock` device and the capabilities `config` selects launched from
    /// `capability_provider`, bound to `capability_handles` and declaring their guest channels
    /// on the new process's channels; with `incoming`, it waits
    /// paused for migration. Its logs take the
    /// next number in the VM directory's logs.
    ///
    /// # Assumptions
    /// - The runtime directory exists and is empty; `drives` exist.
    ///
    /// # Errors
    /// - Invalid `config`, the host has no vsock, a capability fails to launch, or the RAM
    ///   can't be shared.
    /// - QEMU fails to start, exits, or does not answer QMP in time; the error includes its log.
    /// - The running QEMU's version differs from `restore_version`.
    /// - The socket directory cannot be created, or its paths exceed the Unix socket limit.
    /// - The logs can't be listed, paths are not UTF-8, the log file cannot be created, a
    ///   capability fails to launch, the RAM's file descriptor can't be copied, or QEMU cannot
    ///   be spawned.
    /// - QEMU's cgroup can't be created; QEMU is killed.
    #[instrument(skip_all)]
    #[expect(
        clippy::too_many_arguments,
        reason = "Each service is passed on its own"
    )]
    pub(super) async fn launch(
        config: Config,
        directory: PathBuf,
        drives: Drives,
        ram: GuestRam,
        restore_version: Option<&Value>,
        channels: ChannelPositions,
        token: i64,
        platform: String,
        capability_provider: &CapabilityProvider,
        capability_handles: &CapabilityHandles,
    ) -> Result<(Self, Guest)> {
        let (vsock, accepted) = VsockDevice::listen()?;
        let channels = Connection::start(accepted, channels);
        let guest = Guest::new(channels.declare(EXEC));
        let sockets = Arc::new(Sockets::create()?);
        let logs = Logs::of(&directory);
        let number = logs.next_number()?;
        let (mut cmd, lives) = command::build(
            &config,
            &directory,
            &drives,
            &ram,
            &sockets,
            &vsock,
            &channels,
            capability_provider,
            capability_handles,
            restore_version.is_some(),
            number,
        )?;

        let mut child = cmd.spawn().context("launch qemu-system-x86_64")?;
        let cgroup = Cgroup::create(
            child
                .id()
                .expect("A child that was never waited on has a PID"),
        )?;
        let log = logs.qemu(number);

        let version = wait_for_qmp(&mut child, sockets.qmp(), &log).await?;
        if let Some(expected) = restore_version {
            ensure!(
                &version == expected,
                "checkpoint requires matching QEMU version: {expected}, got {version}"
            );
        }

        let qmp = Qmp::new(&sockets);
        let qga = Qga::new(&sockets);

        let process = Self {
            child,
            ram,
            lives,
            cgroup,
            log,
            qmp,
            qga,
            channels,
            config,
            version,
            directory,
            token,
            platform,
        };

        Ok((process, guest))
    }

    /// Waits until the guest is ready, for at most `limit`: until haas-agent's end of the
    /// `exec` channel has connected to this process's channels. On a boot it starts once
    /// qemu-guest-agent and the guest contract are up; on a restore it reconnects as soon as
    /// the restore resets its old connection.
    ///
    /// # Errors
    /// - QEMU exits, the guest breaks its channels' protocol, or `limit` passes.
    pub(super) async fn wait_until_ready(&mut self, limit: Duration) -> Result<()> {
        let connected = self.channels.connected(EXEC);
        let child = &mut self.child;
        let ready = self.channels.unless_ended(async {
            tokio::select! {
                connected = connected => connected,
                status = child.wait() => Err(anyhow!("QEMU exited: {status:?}")),
            }
        });

        timeout(limit, ready)
            .await
            .with_context(|| format!("The guest wasn't ready within {limit:?}"))??
    }

    /// The guest's clock, read through the guest agent.
    ///
    /// # Errors
    /// - The guest agent fails.
    pub(super) async fn time(&self) -> Result<SystemTime> {
        let nanos = self.qga.time().await?;

        Ok(UNIX_EPOCH + Duration::from_nanos(nanos))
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
    pub(super) async fn kill(&mut self) -> Result<()> {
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

    /// Stops the guest's CPUs.
    ///
    /// # Errors
    /// - QMP fails.
    pub(super) async fn stop(&self) -> Result<()> {
        self.qmp
            .execute("stop", json!({}))
            .instrument(info_span!("stop"))
            .await?;

        Ok(())
    }

    /// Restarts the guest's CPUs and sets its clock.
    ///
    /// # Errors
    /// - QMP or the guest agent fails.
    pub(super) async fn resume(&self) -> Result<()> {
        self.qmp
            .execute("cont", json!({}))
            .instrument(info_span!("cont"))
            .await?;

        self.set_clock().await
    }

    /// Sets the guest's clock to this host's. A guest's clock stands still while its CPUs are
    /// stopped, so it falls behind by every pause and resumes a save at the time it was taken.
    ///
    /// # Errors
    /// - The guest agent fails.
    pub(super) async fn set_clock(&self) -> Result<()> {
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?;
        self.qga
            .set_time(now.as_nanos() as u64)
            .instrument(info_span!("set_clock"))
            .await
    }
}

/// Waits for the QMP socket to answer and returns the QEMU version.
async fn wait_for_qmp(child: &mut Child, socket: &Path, log: &Path) -> Result<Value> {
    poll(QMP_STARTUP_TIMEOUT, "QMP startup timed out", || {
        let exited = child.try_wait();

        async move {
            if let Some(status) = exited? {
                bail!(
                    "QEMU exited {status}: {}",
                    tokio::fs::read_to_string(log).await?
                );
            }

            let version = timeout(
                QMP_PROBE_TIMEOUT,
                qmp_request(socket, "query-version", json!({})),
            )
            .await;

            Ok(version.ok().and_then(Result::ok))
        }
    })
    .await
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
