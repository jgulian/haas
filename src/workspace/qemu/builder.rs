use anyhow::Result;
use std::path::{Path, PathBuf};
use tokio::process::Command;

use crate::network::NetworkAttachment;

use super::{
    Accelerator, Qemu, SshConfig,
    config::Config,
    process::{RuntimeDirectory, checked},
    workspace_disk,
};

#[derive(Clone, Debug)]
pub struct QemuBuilder {
    config: Config,
    disk: PathBuf,
    seed: Option<PathBuf>,
}

impl QemuBuilder {
    /// Input qcow2 is flattened into a private writable disk, never modified.
    pub fn new(disk: impl AsRef<Path>) -> Self {
        Self {
            config: Config {
                memory_mib: 2048,
                cpus: 2,
                ssh: SshConfig::default(),
                accelerator: Accelerator::Kvm,
                machine: "q35".into(),
                cpu: "qemu64".into(),
                socket_network: false,
            },
            disk: disk.as_ref().into(),
            seed: None,
        }
    }

    pub(crate) fn disk_path(&self) -> &Path {
        &self.disk
    }

    pub fn memory_mib(mut self, value: u32) -> Self {
        self.config.memory_mib = value;

        self
    }

    pub fn cpus(mut self, value: u16) -> Self {
        self.config.cpus = value;

        self
    }

    pub fn seed(mut self, value: impl AsRef<Path>) -> Self {
        self.seed = Some(value.as_ref().into());

        self
    }

    pub fn ssh(mut self, value: SshConfig) -> Self {
        self.config.ssh = value;

        self
    }

    pub fn accelerator(mut self, value: Accelerator) -> Self {
        self.config.accelerator = value;

        self
    }

    /// Builds the /workspace disk from a tar.gz archive. The caller owns storage: the parent
    /// must exist, the target must be new, and files are retained.
    pub async fn spawn(
        mut self,
        archive: impl AsRef<Path>,
        work_dir: impl AsRef<Path>,
        attachment: Option<NetworkAttachment>,
    ) -> Result<Qemu> {
        self.config.socket_network = attachment.is_some();

        let work = RuntimeDirectory::create(work_dir.as_ref())?;

        checked(
            Command::new("qemu-img")
                .args(["convert", "-f", "qcow2", "-O", "qcow2"])
                .arg(&self.disk)
                .arg(work.path().join("disk.qcow2")),
        )
        .await?;

        workspace_disk::create(archive.as_ref(), &work.path().join(workspace_disk::FILE)).await?;

        if let Some(seed) = self.seed {
            tokio::fs::copy(seed, work.path().join("seed.img")).await?;
        }

        Qemu::launch(self.config, work, None, attachment).await
    }
}
