use anyhow::{Context, Result};
use std::{
    fs::Permissions,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
};

use crate::{
    network::NetworkAttachment,
    vm::{
        VmDirectory,
        fs::{copy_sync, sync_file},
    },
};

use super::{
    Accelerator, Qemu, SshConfig,
    config::Config,
    disk,
    layout::{DiskChains, DiskFiles, ImageFiles},
    lifecycle::Machine,
};

/// Configuration for a first spawn from a base image, and the `Vm::Config` of [`Qemu`].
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

    /// Creates the VM's disks, image files and runtime, then launches it.
    ///
    /// # Assumptions
    /// - `directory` contains no runtime, disks or image files yet.
    ///
    /// # Errors
    /// - `directory` does not exist; the disk, archive, seed or identity cannot be read.
    /// - `qemu-img`, `tar`, `mkfs.ext4` or `debugfs` fail, or file system errors.
    /// - Launch errors, as for `restore`.
    ///
    /// # Steps
    /// 1. Copy the base image into a private qcow2 and build the workspace disk from `archive`.
    /// 2. Copy the seed and SSH identity into the VM directory.
    /// 3. Launch QEMU on the new disks.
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
        let disks = DiskFiles::of(&directory);
        tokio::fs::create_dir(disks.path()).await?;
        let chains = DiskChains {
            os: vec![DiskFiles::os(1)],
            workspace: vec![DiskFiles::flat_workspace(1)],
        };

        disk::convert(
            &self.disk,
            Some("qcow2"),
            "qcow2",
            &disks.file(&chains.os[0]),
        )
        .await?;

        disk::create_workspace(archive.as_ref(), &disks.file(&chains.workspace[0])).await?;

        let image = ImageFiles::of(&directory);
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

        Ok(Qemu::new(
            Machine::launch(self.config, directory, chains, None, attachment).await?,
        ))
    }
}
