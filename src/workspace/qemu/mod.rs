mod accelerator;
mod builder;
mod checkpoint;
mod config;
mod image;
mod network;
mod offline;
mod process;
mod qmp;
mod ssh;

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

use crate::{network::NetworkAttachment, workspace::Vm};

pub use accelerator::Accelerator;
pub use builder::QemuBuilder;
use checkpoint::Destination;
use config::Config;
pub use config::SshConfig;
pub use image::{Image, ImageMetadata, alpine};
use offline::QemuOfflineDisk;
use process::{Process, RuntimeDirectory};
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
    ssh: Ssh,
    config: Config,
    version: Value,
    work: RuntimeDirectory,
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

    pub fn runtime_path(&self) -> &Path {
        self.inner.work.path()
    }

    pub fn qmp_socket_path(&self) -> &Path {
        self.inner.qmp.socket()
    }

    async fn launch(
        config: Config,
        work: RuntimeDirectory,
        restore_version: Option<&Value>,
        attachment: Option<NetworkAttachment>,
    ) -> Result<Self> {
        let config = config.resolve().await?;
        let mut process = Process::spawn(&config, &work, restore_version.is_some(), attachment)?;

        let version = process.wait_for_qmp(&work).await?;
        if let Some(expected) = restore_version {
            ensure!(
                &version == expected,
                "checkpoint requires matching QEMU version: {expected}, got {version}"
            );
        }

        let qmp = Qmp::new(process.qmp_socket());
        let ssh_port = network::ssh_port(&qmp).await?;

        Ok(Self {
            inner: Arc::new(Inner {
                process: Mutex::new(process),
                qmp,
                ssh: Ssh::new(config.ssh.clone(), ssh_port, work.path()),
                config,
                version,
                work,
            }),
        })
    }

    /// Restore into a new manager-owned runtime directory; the parent must exist.
    pub async fn restore_with_attachment(
        checkpoint: &Path,
        work_dir: &Path,
        attachment: Option<NetworkAttachment>,
    ) -> Result<Self> {
        let (path, manifest, work) =
            checkpoint::unpack(checkpoint, work_dir, attachment.is_some()).await?;
        let vm = Self::launch(
            manifest.config,
            work,
            Some(&manifest.qemu_version),
            attachment,
        )
        .await?;
        checkpoint::load(&vm.inner.qmp, &path).await?;

        Ok(vm)
    }

    /// With `hibernate`, a successful capture leaves the CPUs stopped; otherwise they resume.
    async fn capture(&self, path: &Path, hibernate: bool) -> Result<()> {
        ensure!(
            !self.inner.config.socket_network || hibernate,
            "Socket network sessions cannot be cloned; use hibernate"
        );
        let mut process = self.inner.process.lock().await;

        let destination = Destination::create(path).await?;
        self.inner.qmp.execute("stop", json!({})).await?;

        let saved = checkpoint::save(
            &self.inner.qmp,
            self.runtime_path(),
            &self.inner.config,
            &self.inner.version,
            destination,
        )
        .await;
        if hibernate && saved.is_ok() {
            process.stopped = true;
        } else {
            self.inner
                .qmp
                .execute("cont", json!({}))
                .await
                .context("failed to resume source after checkpoint attempt")?;
            process.stopped = false;
        }

        saved
    }

    /// Locks the guest, resuming CPUs left stopped by a hibernation whose caller went away.
    async fn running(&self) -> Result<MutexGuard<'_, Process>> {
        let mut process = self.inner.process.lock().await;
        if process.stopped {
            self.inner.qmp.execute("cont", json!({})).await?;
            process.stopped = false;
        }

        Ok(process)
    }
}

#[async_trait]
impl Vm for Qemu {
    type Config = QemuBuilder;
    type OfflineDisk = QemuOfflineDisk;

    /// Pauses during capture; the source resumes even if checkpoint creation fails.
    /// Cancellation detaches the operation so capture/resume can finish safely.
    async fn persist(&self, checkpoint: &Path) -> Result<()> {
        let vm = Self {
            inner: self.inner.clone(),
        };
        let checkpoint = checkpoint.to_path_buf();
        tokio::spawn(async move { vm.capture(&checkpoint, false).await }).await?
    }

    /// Commits a checkpoint and leaves the CPUs stopped; failure resumes them.
    /// Cancellation detaches the operation like `persist`.
    async fn hibernate(&self, checkpoint: &Path) -> Result<()> {
        let vm = Self {
            inner: self.inner.clone(),
        };
        let checkpoint = checkpoint.to_path_buf();
        tokio::spawn(async move { vm.capture(&checkpoint, true).await }).await?
    }

    async fn restore(checkpoint: &Path, work_dir: &Path) -> Result<Self> {
        Self::restore_with_attachment(checkpoint, work_dir, None).await
    }

    async fn open_offline_disk(checkpoint: &Path) -> Result<Self::OfflineDisk> {
        QemuOfflineDisk::open(checkpoint).await
    }

    async fn spawn(config: Self::Config, work_dir: &Path) -> Result<(Self, ImageMetadata)> {
        let image = ImageMetadata::read(config.disk_path()).await?;
        let vm = config.spawn(work_dir, None).await?;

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

    async fn scp_to(&self, source: &Path, destination: &str) -> Result<()> {
        let _process = self.running().await?;

        self.inner.ssh.scp_to(source, destination).await
    }

    async fn kill(self) -> Result<()> {
        self.inner.process.lock().await.terminate().await
    }
}
