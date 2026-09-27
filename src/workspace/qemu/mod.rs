mod accelerator;
mod agent;
mod builder;
mod checkpoint;
mod config;
mod image;
mod network;
mod offline;
mod process;
mod qmp;
mod ssh;
mod workspace_disk;

#[cfg(test)]
#[path = "../../../tests/autogen/qemu_protocol.rs"]
mod protocol_tests;

use anyhow::{Context, Result, bail, ensure};
use async_trait::async_trait;
use serde_json::{Value, json};
use std::{path::Path, sync::Arc, time::Duration};
use tokio::{
    sync::{Mutex, MutexGuard},
    time::sleep,
};
use tracing::{Instrument, info_span, instrument};

use crate::{
    network::NetworkAttachment,
    workspace::{
        Vm,
        layout::{
            CheckpointHeader, CheckpointKind, CheckpointSlot, DiskChains, SlotFiles, VmDirectory,
        },
    },
};

pub use accelerator::Accelerator;
use agent::Agent;
pub use builder::QemuBuilder;
use checkpoint::Manifest;
use config::Config;
pub use config::SshConfig;
pub use image::{Image, ImageMetadata, alpine};
use offline::QemuOfflineDisk;
use process::Process;
use qmp::Qmp;
pub use ssh::CommandOutput;
use ssh::Ssh;

const OP_TIMEOUT: Duration = Duration::from_secs(300);

struct Inner {
    /// Guards the child and its network adapter, and serializes guest operations:
    /// SSH and SCP never run while a capture has the CPUs stopped, and teardown
    /// never races another operation.
    process: Mutex<Process>,
    qmp: Qmp,
    agent: Agent,
    ssh: Ssh,
    config: Config,
    version: Value,
    directory: VmDirectory,
}

/// Owns one VM independently of the caller's stack. Drop kills a still-running
/// child as a fallback; call shutdown/kill to await and reap termination.
pub struct Qemu {
    inner: Arc<Inner>,
}

impl Qemu {
    pub fn builder(disk: impl AsRef<Path>) -> QemuBuilder {
        QemuBuilder::new(disk)
    }

    pub fn qmp_socket_path(&self) -> &Path {
        self.inner.qmp.socket()
    }

    async fn launch(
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

        let version = process
            .wait_for_qmp(&directory.runtime().qemu_log())
            .await?;
        if let Some(expected) = restore_version {
            ensure!(
                &version == expected,
                "checkpoint requires matching QEMU version: {expected}, got {version}"
            );
        }

        let qmp = Qmp::new(process.qmp_socket());
        let agent = Agent::new(process.agent_socket());
        let ssh_port = network::ssh_port(&qmp).await?;

        Ok(Self {
            inner: Arc::new(Inner {
                process: Mutex::new(process),
                qmp,
                agent,
                ssh: Ssh::new(
                    config.ssh.clone(),
                    ssh_port,
                    directory.runtime().known_hosts(),
                ),
                config,
                version,
                directory,
            }),
        })
    }

    /// Starts a new runtime from a slot of either kind, writing to new overlays on its disks.
    #[instrument(name = "restore", skip_all)]
    pub async fn restore_with_attachment(
        directory: &VmDirectory,
        slot: CheckpointSlot,
        attachment: Option<NetworkAttachment>,
    ) -> Result<Self> {
        let directory = VmDirectory::new(tokio::fs::canonicalize(directory.path()).await?);
        let slot = directory.slot(slot);
        let (manifest, disks) = checkpoint::unpack(&directory, &slot, attachment.is_some()).await?;
        let kind = manifest.header.kind;
        let vm = Self::launch(
            manifest.config,
            directory,
            disks,
            Some(&manifest.qemu_version),
            attachment,
        )
        .await?;
        checkpoint::load(&vm.inner.qmp, &slot).await?;

        if kind == CheckpointKind::Hibernate {
            vm.inner.agent.thaw().instrument(info_span!("thaw")).await?;
        }

        Ok(vm)
    }

    /// Pauses only to snapshot the disks and save RAM, then makes the slot durable while running.
    #[instrument(name = "persist", skip(self))]
    async fn persist_into(&self, slot: CheckpointSlot, generation: u64) -> Result<()> {
        let mut process = self.running().await?;
        let directory = &self.inner.directory;
        directory
            .remove_unreferenced_disks(Some(&process.disks))
            .await
            .context("Remove unreferenced disk files")?;
        let slot = self.empty_slot(slot).await?;
        let disks = directory.disks();
        let frozen = process.disks.clone();
        let overlays = checkpoint::overlays(&disks, &frozen, disks.next_number().await?).await?;

        let (saved, resumed) = async {
            process.stopped = true;
            let saved = async {
                self.inner
                    .qmp
                    .execute("stop", json!({}))
                    .instrument(info_span!("stop"))
                    .await?;
                checkpoint::snapshot(&self.inner.qmp, &disks, &overlays).await?;
                process.disks = overlays;

                checkpoint::save_memory(&self.inner.qmp, &slot).await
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

    /// Captures frozen filesystems and flat disks, leaving the guest stopped only on success.
    #[instrument(name = "hibernate", skip(self))]
    async fn hibernate_into(&self, slot: CheckpointSlot, generation: u64) -> Result<()> {
        let mut process = self.running().await?;
        let directory = &self.inner.directory;
        directory
            .remove_unreferenced_disks(Some(&process.disks))
            .await
            .context("Remove unreferenced disk files")?;
        let slot = self.empty_slot(slot).await?;
        let synced = self
            .inner
            .ssh
            .exec_with_input("sync", &[], None)
            .instrument(info_span!("guest_sync"))
            .await?;
        ensure!(synced.success(), "guest sync failed: {}", synced.stderr);

        process.stopped = true;
        let saved = async {
            self.inner
                .agent
                .freeze()
                .instrument(info_span!("fsfreeze"))
                .await?;
            self.inner
                .qmp
                .execute("stop", json!({}))
                .instrument(info_span!("stop"))
                .await?;
            checkpoint::save_memory(&self.inner.qmp, &slot).await?;
            let disks = directory.disks();
            let flat =
                checkpoint::flatten(&disks, &process.disks, disks.next_number().await?).await?;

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

    async fn empty_slot(&self, slot: CheckpointSlot) -> Result<SlotFiles> {
        let slot = self.inner.directory.slot(slot);
        tokio::fs::create_dir(slot.path())
            .await
            .with_context(|| format!("Create empty checkpoint slot {}", slot.path().display()))?;

        Ok(slot)
    }

    fn manifest(&self, kind: CheckpointKind, generation: u64, disks: DiskChains) -> Manifest {
        let mut config = self.inner.config.clone();
        config.ssh.identity_file = None;

        Manifest {
            header: CheckpointHeader {
                kind,
                generation,
                disks,
            },
            config,
            qemu_version: self.inner.version.clone(),
        }
    }

    /// Locks the guest, resuming one a hibernation left stopped for a caller that went away.
    async fn running(&self) -> Result<MutexGuard<'_, Process>> {
        let mut process = self.inner.process.lock().await;
        if process.stopped {
            self.resume(&mut process).await?;
        }

        Ok(process)
    }

    /// Stays marked stopped until both steps succeed, so the next operation retries.
    async fn resume(&self, process: &mut Process) -> Result<()> {
        self.inner.qmp.execute("cont", json!({})).await?;
        self.inner.agent.thaw().await?;
        process.stopped = false;

        Ok(())
    }

    /// Restarts CPUs of a guest whose filesystems were never frozen, without the guest agent.
    async fn cont(&self, process: &mut Process) -> Result<()> {
        self.inner
            .qmp
            .execute("cont", json!({}))
            .instrument(info_span!("cont"))
            .await?;
        process.stopped = false;

        Ok(())
    }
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

#[async_trait]
impl Vm for Qemu {
    type Config = QemuBuilder;
    type OfflineDisk = QemuOfflineDisk;

    /// The guest resumes even if checkpoint creation fails, and cancellation detaches.
    async fn persist(&self, slot: CheckpointSlot, generation: u64) -> Result<()> {
        let vm = Self {
            inner: self.inner.clone(),
        };
        tokio::spawn(async move { vm.persist_into(slot, generation).await }).await?
    }

    /// Leaves the guest stopped and frozen; failure resumes and thaws it, and cancellation detaches.
    async fn hibernate(&self, slot: CheckpointSlot, generation: u64) -> Result<()> {
        let vm = Self {
            inner: self.inner.clone(),
        };
        tokio::spawn(async move { vm.hibernate_into(slot, generation).await }).await?
    }

    async fn restore(directory: &VmDirectory, slot: CheckpointSlot) -> Result<Self> {
        Self::restore_with_attachment(directory, slot, None).await
    }

    async fn open_offline_disk(slot: &SlotFiles) -> Result<Self::OfflineDisk> {
        QemuOfflineDisk::open(slot).await
    }

    async fn spawn(
        config: Self::Config,
        archive: &Path,
        directory: &VmDirectory,
    ) -> Result<(Self, ImageMetadata)> {
        let image = ImageMetadata::read(config.disk_path()).await?;
        let vm = config.spawn(archive, directory, None).await?;

        Ok((vm, image))
    }

    /// Wait for guest SSH without changing guest configuration.
    async fn wait_until_ready(&self) -> Result<()> {
        loop {
            let mut process = self.running().await?;
            if let Some(status) = process.child.try_wait()? {
                bail!("QEMU exited: {status}");
            }

            if self.inner.ssh.ready().await {
                return Ok(());
            }

            drop(process);
            sleep(Duration::from_secs(1)).await;
        }
    }

    async fn exec_with_input(
        &self,
        command: &str,
        input: &[u8],
        duration: Option<Duration>,
    ) -> Result<CommandOutput> {
        let _process = self.running().await?;

        self.inner
            .ssh
            .exec_with_input(command, input, duration)
            .await
    }

    async fn kill(self) -> Result<()> {
        self.inner.process.lock().await.terminate().await
    }
}
