//! Launch, restore, checkpoint capture and guest pause state of one running VM.
use anyhow::{Context, Result, bail, ensure};
use serde_json::{Value, json};
use std::{path::Path, time::Duration};
use tokio::{
    sync::{Mutex, MutexGuard},
    time::{sleep, timeout},
};
use tracing::{Instrument, info_span, instrument};

use crate::{
    network::NetworkAttachment,
    vm::{CheckpointHeader, CheckpointKind, CheckpointSlot, CommandOutput, VmDirectory},
};

use super::{
    checkpoint::{self, Manifest},
    config::Config,
    control::{GuestAgent, Qmp, Ssh, qmp_request},
    disk,
    host::{QMP_PROBE_TIMEOUT, QMP_STARTUP_TIMEOUT, poll},
    layout::{self, DiskChains, DiskFiles, Runtime, Slot, SlotHeader},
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
    directory: VmDirectory,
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
        directory: VmDirectory,
        disks: DiskChains,
        restore_version: Option<&Value>,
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
        })
    }

    /// Starts a new runtime from a slot, resuming the guest where it was captured.
    ///
    /// # Assumptions
    /// - The slot holds a complete checkpoint written by this backend.
    /// - The previous runtime directory was removed.
    /// - `attachment` is `Some` exactly when the checkpointed VM was spawned with one.
    ///
    /// # Errors
    /// - File system and `qemu-img` failures while preparing overlays.
    /// - Launch errors (see [`Self::launch`]), migration failures, or a guest agent that
    ///   does not thaw after a hibernation. A partly started runtime is left for cleanup.
    ///
    /// # Steps
    /// 1. Create fresh overlays on the slot's disk chains.
    /// 2. Launch QEMU paused for incoming migration and stream the saved memory in.
    /// 3. Thaw guest filesystems if the slot is a hibernation.
    pub(super) async fn restore(
        directory: &VmDirectory,
        slot: CheckpointSlot,
        attachment: Option<NetworkAttachment>,
    ) -> Result<Self> {
        let directory = VmDirectory::new(tokio::fs::canonicalize(directory.path()).await?);
        let slot = Slot::of(&directory, slot);
        let (manifest, disks) = checkpoint::unpack(&directory, &slot).await?;
        let kind = manifest.header.checkpoint.kind;
        let machine = Self::launch(
            manifest.config,
            directory,
            disks,
            Some(&manifest.qemu_version),
            attachment,
        )
        .await?;
        checkpoint::load(&machine.qmp, &slot).await?;

        if kind == CheckpointKind::Hibernate {
            machine
                .guest_agent
                .thaw()
                .instrument(info_span!("thaw"))
                .await?;
        }

        Ok(machine)
    }

    pub(super) fn qmp_socket_path(&self) -> &Path {
        self.qmp.socket()
    }

    /// Writes a crash-consistent checkpoint, pausing only while disks and RAM are captured.
    ///
    /// # Assumptions
    /// - `slot` does not exist.
    ///
    /// # Errors
    /// - QMP, migration, `qemu-img` or file system failures. The guest is always resumed;
    ///   a resume failure is attached. The slot may hold partial files but no manifest,
    ///   so it is never restorable.
    ///
    /// # Steps
    /// 1. Remove unreferenced disk files and prepare new overlays on the current chains.
    /// 2. Stop CPUs, switch both drives to the overlays, stream RAM into the slot, resume.
    /// 3. Sync the frozen chains and memory, then write the manifest last.
    #[instrument(name = "persist", skip(self))]
    pub(super) async fn persist(&self, slot: CheckpointSlot, generation: u64) -> Result<()> {
        let mut process = self.running().await?;
        let directory = &self.directory;
        layout::remove_unreferenced_disks(directory, Some(&process.disks))
            .await
            .context("Remove unreferenced disk files")?;
        let slot = self.empty_slot(slot).await?;
        let disks = DiskFiles::of(directory);
        let frozen = process.disks.clone();
        let overlays = disk::overlays(&disks, &frozen, disks.next_number().await?).await?;

        let (saved, resumed) = async {
            process.stopped = true;
            let saved = async {
                self.qmp
                    .execute("stop", json!({}))
                    .instrument(info_span!("stop"))
                    .await?;
                checkpoint::snapshot(&self.qmp, &disks, &overlays).await?;
                process.disks = overlays;

                checkpoint::save_memory(&self.qmp, &slot).await
            }
            .await;
            let resumed = self.cont(&mut process).await;

            (saved, resumed)
        }
        .instrument(info_span!("pause"))
        .await;
        finish(saved, resumed)?;

        checkpoint::commit(
            &self.manifest(CheckpointKind::Persist, generation, frozen),
            directory,
            &slot,
        )
        .await
    }

    /// Writes a flat-disk checkpoint and leaves the guest stopped and frozen for `kill`.
    ///
    /// # Assumptions
    /// - `slot` does not exist.
    /// - The guest agent is running; the image starts it before SSH becomes ready.
    ///
    /// # Errors
    /// - Guest `sync`, guest agent, QMP, migration, `qemu-img` or file system failures.
    ///   The guest is resumed and thawed; a resume failure is attached. The slot may hold
    ///   partial files but no manifest, so it is never restorable.
    ///
    /// # Steps
    /// 1. Sync the guest, freeze its filesystems and stop CPUs.
    /// 2. Stream RAM into the slot and flatten both disk chains.
    /// 3. Sync everything, then write the manifest last.
    #[instrument(name = "hibernate", skip(self))]
    pub(super) async fn hibernate(&self, slot: CheckpointSlot, generation: u64) -> Result<()> {
        let mut process = self.running().await?;
        let directory = &self.directory;
        layout::remove_unreferenced_disks(directory, Some(&process.disks))
            .await
            .context("Remove unreferenced disk files")?;
        let slot = self.empty_slot(slot).await?;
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
            checkpoint::save_memory(&self.qmp, &slot).await?;
            let disks = DiskFiles::of(directory);
            let flat = disk::flatten(&disks, &process.disks, disks.next_number().await?).await?;

            checkpoint::commit(
                &self.manifest(CheckpointKind::Hibernate, generation, flat),
                directory,
                &slot,
            )
            .await
        }
        .await;
        if saved.is_err() {
            let resumed = self.resume(&mut process).await;
            finish(saved, resumed)?;
        }

        Ok(())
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

    pub(super) async fn kill(&self) -> Result<()> {
        self.process.lock().await.terminate().await
    }

    async fn empty_slot(&self, slot: CheckpointSlot) -> Result<Slot> {
        let slot = Slot::of(&self.directory, slot);
        tokio::fs::create_dir(slot.path())
            .await
            .with_context(|| format!("Create empty checkpoint slot {}", slot.path().display()))?;

        Ok(slot)
    }

    fn manifest(&self, kind: CheckpointKind, generation: u64, disks: DiskChains) -> Manifest {
        let mut config = self.config.clone();
        config.ssh.identity_file = None;

        Manifest {
            header: SlotHeader {
                checkpoint: CheckpointHeader { kind, generation },
                disks,
            },
            config,
            qemu_version: self.version.clone(),
        }
    }

    /// Locks the guest, resuming one a hibernation left stopped for a caller that went away.
    async fn running(&self) -> Result<MutexGuard<'_, Process>> {
        let mut process = self.process.lock().await;
        if process.stopped {
            self.resume(&mut process).await?;
        }

        Ok(process)
    }

    /// Stays marked stopped until both steps succeed, so the next operation retries.
    async fn resume(&self, process: &mut Process) -> Result<()> {
        self.qmp.execute("cont", json!({})).await?;
        self.guest_agent.thaw().await?;
        process.stopped = false;

        Ok(())
    }

    /// Restarts CPUs of a guest whose filesystems were never frozen, without the guest guest_agent.
    async fn cont(&self, process: &mut Process) -> Result<()> {
        self.qmp
            .execute("cont", json!({}))
            .instrument(info_span!("cont"))
            .await?;
        process.stopped = false;

        Ok(())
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
fn finish(saved: Result<()>, resumed: Result<()>) -> Result<()> {
    match (saved, resumed) {
        (Err(error), Err(resume)) => Err(error.context(format!(
            "failed to resume source after checkpoint attempt: {resume:#}"
        ))),
        (Err(error), Ok(())) => Err(error),
        (Ok(()), resumed) => resumed.context("failed to resume source after checkpoint"),
    }
}
