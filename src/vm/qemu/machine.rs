//! One running QEMU process and the control channels into it: launching it, the primitives
//! saves are built from, and stopping it. Saves themselves live in [`super::checkpoint`].
use anyhow::{Result, bail, ensure};
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::time::{sleep, timeout};
use tracing::{Instrument, info_span, instrument};

use crate::{
    capabilities::{CapabilityHandles, CapabilityProvider},
    vm::Usage,
};

use super::{
    config::Config,
    control::{Guest, GuestAgent, Qmp, qmp_request},
    host::{QMP_PROBE_TIMEOUT, QMP_STARTUP_TIMEOUT, poll},
    layout::{DiskChains, Runtime},
    process::Process,
};

/// The running VM behind a `Qemu` handle: the QEMU child (through [`Process`]), the clients
/// for its QMP and guest agent channels, and what every save of it records.
pub(super) struct Machine {
    pub(super) process: Process,
    pub(super) qmp: Qmp,
    pub(super) guest_agent: GuestAgent,
    pub(super) config: Config,
    /// The running QEMU's version, which a restore must match.
    pub(super) version: Value,
    pub(super) directory: PathBuf,
    /// Part of the name of every disk file this VM creates.
    pub(super) token: i64,
    pub(super) platform: String,
}

impl Machine {
    /// Starts QEMU on `disks`, with the capabilities `config` selects launched from `capability_provider`,
    /// and waits until QMP answers.
    ///
    /// With `restore_version`, QEMU waits paused for incoming migration instead of booting.
    ///
    /// # Assumptions
    /// - The runtime directory exists and is empty; `disks` exist in the VM's `disks/`.
    ///
    /// # Errors
    /// - Invalid `config`, or a capability fails to launch.
    /// - QEMU fails to start, exits, or does not answer QMP in time; the error includes its log.
    /// - The running QEMU's version differs from `restore_version`.
    #[instrument(skip_all)]
    #[expect(
        clippy::too_many_arguments,
        reason = "Each service is passed on its own"
    )]
    pub(super) async fn launch(
        config: Config,
        directory: PathBuf,
        disks: DiskChains,
        restore_version: Option<&Value>,
        token: i64,
        platform: String,
        capability_provider: &CapabilityProvider,
        capability_handles: &CapabilityHandles,
    ) -> Result<Self> {
        let mut process = Process::spawn(
            &config,
            &directory,
            disks,
            &Guest::qemu_arguments(),
            restore_version.is_some(),
            capability_provider,
            capability_handles,
        )?;

        let version = wait_for_qmp(&mut process, &Runtime::of(&directory).qemu_log()).await?;
        if let Some(expected) = restore_version {
            ensure!(
                &version == expected,
                "checkpoint requires matching QEMU version: {expected}, got {version}"
            );
        }

        let qmp = Qmp::new(process.sockets.qmp());
        let guest_agent = GuestAgent::new(process.sockets.guest_agent());

        Ok(Self {
            process,
            qmp,
            guest_agent,
            config,
            version,
            directory,
            token,
            platform,
        })
    }

    /// Polls `guest` and the guest agent once a second until both answer.
    ///
    /// # Errors
    /// - QEMU exits.
    pub(super) async fn wait_until_ready(&mut self, guest: &Guest) -> Result<()> {
        loop {
            if let Some(status) = self.process.child.try_wait()? {
                bail!("QEMU exited: {status}");
            }

            if guest.ready().await && self.guest_agent.answers(QMP_PROBE_TIMEOUT).await {
                return Ok(());
            }

            sleep(Duration::from_secs(1)).await;
        }
    }

    /// The guest's clock, read through the guest agent.
    ///
    /// # Errors
    /// - The guest agent fails.
    pub(super) async fn time(&self) -> Result<SystemTime> {
        let nanos = self.guest_agent.time().await?;

        Ok(UNIX_EPOCH + Duration::from_nanos(nanos))
    }

    pub(super) fn usage(&self) -> Result<Usage> {
        self.process.usage()
    }

    pub(super) async fn kill(&mut self) -> Result<()> {
        self.process.terminate().await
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

    /// Restarts the guest's CPUs, first thawing its filesystems when they are `frozen`, and
    /// sets its clock.
    ///
    /// # Errors
    /// - QMP or the guest agent fails.
    pub(super) async fn resume(&self, frozen: bool) -> Result<()> {
        async {
            self.qmp.execute("cont", json!({})).await?;
            if frozen {
                self.guest_agent.thaw().await?;
            }

            anyhow::Ok(())
        }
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
        self.guest_agent
            .set_time(now.as_nanos() as u64)
            .instrument(info_span!("set_clock"))
            .await
    }
}

/// Waits for the QMP socket to answer and returns the QEMU version.
async fn wait_for_qmp(process: &mut Process, log: &Path) -> Result<Value> {
    let socket = process.sockets.qmp();

    poll(QMP_STARTUP_TIMEOUT, "QMP startup timed out", || {
        let exited = process.child.try_wait();
        let socket = &socket;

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
