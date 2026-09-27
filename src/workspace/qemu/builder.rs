use anyhow::{Context, Result};
use std::{
    fs::Permissions,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
};
use tokio::process::Command;

use crate::{
    network::NetworkAttachment,
    workspace::{
        helpers::{copy_sync, sync_file},
        layout::{DiskChains, DiskFiles, VmDirectory},
    },
};

use super::{Accelerator, Qemu, SshConfig, config::Config, process::checked, workspace_disk};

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

    /// Creates the VM's runtime and image files inside an existing directory, which must lack them.
    pub async fn spawn(
        mut self,
        archive: impl AsRef<Path>,
        directory: &VmDirectory,
        attachment: Option<NetworkAttachment>,
    ) -> Result<Qemu> {
        self.config.socket_network = attachment.is_some();
        let directory = VmDirectory::new(
            tokio::fs::canonicalize(directory.path())
                .await
                .context("VM directory must exist")?,
        );
        tokio::fs::create_dir(directory.runtime().path()).await?;
        let disks = directory.disks();
        tokio::fs::create_dir(disks.path()).await?;
        let chains = DiskChains {
            os: vec![DiskFiles::os(1)],
            workspace: vec![DiskFiles::flat_workspace(1)],
        };

        checked(
            Command::new("qemu-img")
                .args(["convert", "-f", "qcow2", "-O", "qcow2"])
                .arg(&self.disk)
                .arg(disks.file(&chains.os[0])),
        )
        .await?;

        workspace_disk::create(archive.as_ref(), &disks.file(&chains.workspace[0])).await?;

        let image = directory.image();
        tokio::fs::create_dir(image.path()).await?;
        if let Some(seed) = self.seed {
            copy_sync(seed, image.seed()).await?;
        }
        if let Some(key) = self.config.ssh.identity_file.take() {
            copy_sync(key, image.identity()).await?;
            tokio::fs::set_permissions(image.identity(), Permissions::from_mode(0o600)).await?;
            self.config.ssh.identity_file = Some(image.identity());
        }
        sync_file(image.path()).await?;
        sync_file(directory.path()).await?;

        Qemu::launch(self.config, directory, chains, None, attachment).await
    }
}
