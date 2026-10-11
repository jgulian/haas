//! Launch, restore, save capture and guest pause state of one running VM.
use anyhow::{Context, Result, bail, ensure};
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    sync::{Mutex, MutexGuard},
    time::{sleep, timeout},
};
use tracing::{Instrument, info_span, instrument};

use crate::{
    network::NetworkAttachment,
    vm::{CommandOutput, Usage},
};

use super::{
    checkpoint::{self, CheckpointKind, Manifest},
    config::Config,
    control::{GuestAgent, Qmp, Ssh, qmp_request},
    disk,
    host::{QMP_PROBE_TIMEOUT, QMP_STARTUP_TIMEOUT, poll},
    layout::{self, DiskChains, DiskFiles, ImageFiles, Runtime},
    process::Process,
};

/// The running VM behind a `Qemu` handle.
///
/// Owns the QEMU child (through [`Process`]) and the clients for its QMP, guest agent
/// and SSH channels. Hides the pause bookkeeping: every guest operation goes through
/// the process lock, which resumes a guest a failed or abandoned capture left stopped.
pub(super) struct Machine {
    /// Guards the child and its network adapter, and serializes guest operations:
    /// SSH and SCP never run while a capture has the CPUs stopped, and teardown
    /// never races another operation.
    process: Mutex<Process>,
    qmp: Qmp,
    guest_agent: GuestAgent,
    ssh: Ssh,
    config: Config,
    version: Value,
    directory: PathBuf,
    /// Part of the name of every disk file this VM creates.
    token: i64,
    platform: String,
}

impl Machine {
    /// Starts QEMU on `disks` and waits until QMP answers.
    ///
    /// With `restore_version`, QEMU waits paused for incoming migration instead of booting.
    ///
    /// # Assumptions
    /// - The runtime directory exists and is empty; `disks` exist in the VM's `disks/`.
    ///
    /// # Errors
    /// - Invalid `config` or an identity file that cannot be resolved.
    /// - QEMU fails to start, exits, or does not answer QMP in time; the error includes its log.
    /// - The running QEMU's version differs from `restore_version`.
    pub(super) async fn launch(
        config: Config,
        directory: PathBuf,
        disks: DiskChains,
        restore_version: Option<&Value>,
        token: i64,
        platform: String,
        attachment: Option<NetworkAttachment>,
    ) -> Result<Self> {
        let config = config.resolve().await?;
        let mut process = Process::spawn(
            &config,
            &directory,
            disks,
            restore_version.is_some(),
            attachment,
        )?;

        let version = wait_for_qmp(&mut process, &Runtime::of(&directory).qemu_log()).await?;
        if let Some(expected) = restore_version {
            ensure!(
                &version == expected,
                "checkpoint requires matching QEMU version: {expected}, got {version}"
            );
        }

        let qmp = Qmp::new(process.qmp_socket());
        let guest_agent = GuestAgent::new(process.guest_agent_socket());
        let ssh_port = qmp.ssh_port().await?;

        Ok(Self {
            process: Mutex::new(process),
            qmp,
            guest_agent,
            ssh: Ssh::new(
                config.ssh.clone(),
                ssh_port,
                Runtime::of(&directory).known_hosts(),
            ),
            config,
            version,
            directory,
            token,
            platform,
        })
    }

    /// Starts a new runtime from a save, resuming the guest where it was captured.
    ///
    /// # Assumptions
    /// - `directory` holds every file `manifest` lists, and no VM runs in `directory`.
    /// - No disk file in `directory` is named with `token` yet.
    /// - `attachment` is `Some` exactly when the saved VM was spawned with one.
    ///
    /// # Errors
    /// - File system and `qemu-img` failures while preparing overlays.
    /// - Launch errors (see [`Self::launch`]), migration failures, or a guest agent that
    ///   does not thaw after a hibernation or set the clock. A partly started runtime is left
    ///   for cleanup.
    ///
    /// # Steps
    /// 1. Create fresh overlays on the save's disk chains.
    /// 2. Launch QEMU paused for incoming migration and stream the saved memory in.
    /// 3. Thaw guest filesystems if the save is a hibernation.
    /// 4. Set the guest's clock, which resumes at the time of the save.
    pub(super) async fn restore(
        mut manifest: Manifest,
        directory: &Path,
        token: i64,
        attachment: Option<NetworkAttachment>,
    ) -> Result<Self> {
        let directory = tokio::fs::canonicalize(directory).await?;
        let memory = directory.join(&manifest.memory);
        let disks = checkpoint::unpack(&mut manifest, &directory, token).await?;
        let machine = Self::launch(
            manifest.config,
            directory,
            disks,
            Some(&manifest.qemu_version),
            token,
            manifest.platform,
            attachment,
        )
        .await?;
        checkpoint::load(&machine.qmp, &memory).await?;

        if manifest.kind == CheckpointKind::Hibernate {
            machine
                .guest_agent
                .thaw()
                .instrument(info_span!("thaw"))
                .await?;
        }
        machine.set_clock().await?;

        Ok(machine)
    }

    pub(super) fn qmp_socket_path(&self) -> &Path {
        self.qmp.socket()
    }

    /// Takes a crash-consistent save, pausing only while disks and RAM are captured, and
    /// keeps running on new overlays. The save's own files go in `save`, a path relative to
    /// the VM directory, which it creates.
    ///
    /// # Assumptions
    /// - No earlier save used `save`.
    ///
    /// # Errors
    /// - QMP, migration, `qemu-img` or file system failures. The guest is always resumed;
    ///   a resume failure is attached. `save` may hold a partial memory image.
    ///
    /// # Steps
    /// 1. Remove unreferenced disk files and prepare new overlays on the current chains.
    /// 2. Stop CPUs, switch both drives to the overlays, stream RAM into the memory image,
    ///    resume and set the guest's clock.
    /// 3. Sync the frozen chains and memory.
    #[instrument(name = "persist", skip_all)]
    pub(super) async fn persist(&self, save: &str) -> Result<Manifest> {
        let mut process = self.running().await?;
        let directory = &self.directory;
        let (relative, memory) = self.memory_in(save).await?;
        layout::remove_unreferenced_disks(directory, &process.disks)
            .await
            .context("Remove unreferenced disk files")?;
        let disks = DiskFiles::of(directory);
        let frozen = process.disks.clone();
        let overlays =
            disk::overlays(&disks, &frozen, self.token, disks.next_number().await?).await?;

        let (saved, resumed) = async {
            process.stopped = true;
            let saved = async {
                self.qmp
                    .execute("stop", json!({}))
                    .instrument(info_span!("stop"))
                    .await?;
                checkpoint::snapshot(&self.qmp, &disks, &overlays).await?;
                process.disks = overlays;

                checkpoint::save_memory(&self.qmp, &memory).await
            }
            .await;
            let resumed = self.cont(&mut process).await;

            (saved, resumed)
        }
        .instrument(info_span!("pause"))
        .await;
        finish(saved, resumed)?;

        checkpoint::sync(directory, &frozen, &memory).await?;
        self.manifest(CheckpointKind::Persist, frozen, relative)
            .await
    }

    /// Takes a flat-disk save and leaves the guest stopped and frozen for `kill`. The save's own
    /// files go in `save`, as for [`Self::persist`].
    ///
    /// # Assumptions
    /// - No earlier save used `save`.
    /// - The guest agent is running; the image starts it before SSH becomes ready.
    ///
    /// # Errors
    /// - Guest `sync`, guest agent, QMP, migration, `qemu-img` or file system failures.
    ///   The guest is resumed and thawed; a resume failure is attached. `save` may hold a
    ///   partial memory image.
    ///
    /// # Steps
    /// 1. Sync the guest, freeze its filesystems and stop CPUs.
    /// 2. Stream RAM into the memory image and flatten both disk chains.
    /// 3. Sync the flat disks and memory.
    #[instrument(name = "hibernate", skip_all)]
    pub(super) async fn hibernate(&self, save: &str) -> Result<Manifest> {
        let mut process = self.running().await?;
        let directory = &self.directory;
        let (relative, memory) = self.memory_in(save).await?;
        layout::remove_unreferenced_disks(directory, &process.disks)
            .await
            .context("Remove unreferenced disk files")?;
        let synced = self
            .ssh
            .exec_with_input("sync", &[], None)
            .instrument(info_span!("guest_sync"))
            .await?;
        ensure!(synced.success(), "guest sync failed: {}", synced.stderr);

        process.stopped = true;
        let saved = async {
            self.guest_agent
                .freeze()
                .instrument(info_span!("fsfreeze"))
                .await?;
            self.qmp
                .execute("stop", json!({}))
                .instrument(info_span!("stop"))
                .await?;
            checkpoint::save_memory(&self.qmp, &memory).await?;
            let disks = DiskFiles::of(directory);
            let flat = disk::flatten(
                &disks,
                &process.disks,
                self.token,
                disks.next_number().await?,
            )
            .await?;
            checkpoint::sync(directory, &flat, &memory).await?;

            self.manifest(CheckpointKind::Hibernate, flat, relative)
                .await
        }
        .await;
        if saved.is_err() {
            let resumed = self.resume(&mut process).await;
            return finish(saved, resumed);
        }

        saved
    }

    /// Polls guest SSH once a second until it answers.
    ///
    /// # Errors
    /// - QEMU exits, or resuming a stopped guest fails.
    pub(super) async fn wait_until_ready(&self) -> Result<()> {
        loop {
            let mut process = self.running().await?;
            if let Some(status) = process.child.try_wait()? {
                bail!("QEMU exited: {status}");
            }

            if self.ssh.ready().await {
                return Ok(());
            }

            drop(process);
            sleep(Duration::from_secs(1)).await;
        }
    }

    pub(super) async fn exec_with_input(
        &self,
        command: &str,
        input: &[u8],
        duration: Option<Duration>,
    ) -> Result<CommandOutput> {
        let _process = self.running().await?;

        self.ssh.exec_with_input(command, input, duration).await
    }

    pub(super) async fn exec_files(
        &self,
        command: &str,
        input: Option<&Path>,
        output: Option<&Path>,
        duration: Duration,
    ) -> Result<CommandOutput> {
        let _process = self.running().await?;

        self.ssh.exec_files(command, input, output, duration).await
    }

    /// The guest's clock, read through the guest agent.
    ///
    /// # Errors
    /// - Resuming a stopped guest fails, or the guest agent fails.
    pub(super) async fn time(&self) -> Result<SystemTime> {
        let _process = self.running().await?;
        let nanos = self.guest_agent.time().await?;

        Ok(UNIX_EPOCH + Duration::from_nanos(nanos))
    }

    pub(super) async fn usage(&self) -> Result<Usage> {
        self.process.lock().await.usage()
    }

    pub(super) async fn kill(&self) -> Result<()> {
        self.process.lock().await.terminate().await
    }

    /// Creates `save` in the VM directory and returns its memory image, relative to the VM
    /// directory and as a full path.
    async fn memory_in(&self, save: &str) -> Result<(String, PathBuf)> {
        tokio::fs::create_dir_all(self.directory.join(save)).await?;
        let relative = layout::memory(save);
        let memory = self.directory.join(&relative);

        Ok((relative, memory))
    }

    async fn manifest(
        &self,
        kind: CheckpointKind,
        disks: DiskChains,
        memory: String,
    ) -> Result<Manifest> {
        let mut config = self.config.clone();
        config.ssh.identity_file = None;

        Ok(Manifest {
            kind,
            disks,
            image: ImageFiles::of(&self.directory).relative().await?,
            memory,
            config,
            qemu_version: self.version.clone(),
            platform: self.platform.clone(),
        })
    }

    /// Locks the guest, resuming one a hibernation left stopped for a caller that went away.
    async fn running(&self) -> Result<MutexGuard<'_, Process>> {
        let mut process = self.process.lock().await;
        if process.stopped {
            self.resume(&mut process).await?;
        }

        Ok(process)
    }

    /// Stays marked stopped until every step succeeds, so the next operation retries.
    async fn resume(&self, process: &mut Process) -> Result<()> {
        self.qmp.execute("cont", json!({})).await?;
        self.guest_agent.thaw().await?;
        self.set_clock().await?;
        process.stopped = false;

        Ok(())
    }

    /// Restarts CPUs of a guest whose filesystems were never frozen. Stays marked stopped until
    /// the clock is set too, so the next operation retries.
    async fn cont(&self, process: &mut Process) -> Result<()> {
        self.qmp
            .execute("cont", json!({}))
            .instrument(info_span!("cont"))
            .await?;
        self.set_clock().await?;
        process.stopped = false;

        Ok(())
    }

    /// Sets the guest's clock to this host's. A guest's clock stands still while its CPUs are
    /// stopped, so it falls behind by every pause and resumes a save at the time it was taken.
    ///
    /// # Errors
    /// - The guest agent fails.
    async fn set_clock(&self) -> Result<()> {
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?;
        self.guest_agent
            .set_time(now.as_nanos() as u64)
            .instrument(info_span!("set_clock"))
            .await
    }
}

/// Waits for the QMP socket to answer and returns the QEMU version.
async fn wait_for_qmp(process: &mut Process, log: &Path) -> Result<Value> {
    let socket = process.qmp_socket();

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

/// Returns the capture's error, or else the resume's, attaching a resume failure to a capture one.
fn finish<T>(saved: Result<T>, resumed: Result<()>) -> Result<T> {
    match (saved, resumed) {
        (Err(error), Err(resume)) => Err(error.context(format!(
            "failed to resume source after checkpoint attempt: {resume:#}"
        ))),
        (Err(error), Ok(())) => Err(error),
        (Ok(saved), resumed) => resumed
            .context("failed to resume source after checkpoint")
            .map(|()| saved),
    }
}
