mod workspace_disk;

use anyhow::{Context, Result};
use std::path::{Path, PathBuf};
use tracing::instrument;

use crate::{
    database::Resources,
    workspace::{
        capabilities::{Capabilities, CapabilityHandles, CapabilityProvider},
        channel::ChannelPositions,
    },
};

use super::{
    Accelerator, ImageMetadata, Qemu,
    checkpoint::{
        Chains,
        layout::{DiskChains, DiskFiles, ImageFiles},
    },
    config::Config,
    host::{copy_sync, qemu_img, sync_file},
    process::{Process, layout::Runtime, ram::GuestRam},
};

/// Configuration for a first spawn from a base image.
#[derive(Clone, Debug)]
pub struct QemuBuilder {
    config: Config,
    disk: PathBuf,
    seed: Option<PathBuf>,
    overlay: bool,
}

impl QemuBuilder {
    /// Input qcow2 is flattened into a private writable disk, never modified.
    pub fn new(disk: impl AsRef<Path>) -> Self {
        Self {
            config: Config {
                resources: Resources::default(),
                accelerator: Accelerator::Kvm,
                machine: "q35".into(),
                cpu: "qemu64".into(),
                capabilities: Capabilities::default(),
            },
            disk: disk.as_ref().into(),
            seed: None,
            overlay: false,
        }
    }

    pub fn resources(mut self, value: Resources) -> Self {
        self.config.resources = value;

        self
    }

    pub fn capabilities(mut self, value: Capabilities) -> Self {
        self.config.capabilities = value;

        self
    }

    pub fn seed(mut self, value: impl AsRef<Path>) -> Self {
        self.seed = Some(value.as_ref().into());

        self
    }

    /// Boots the input qcow2 through an overlay instead of a private copy, so the VM's OS disk
    /// holds only what the VM changes.
    ///
    /// # Assumptions
    /// - The input outlives the VM, which is never saved.
    pub(super) fn overlay(mut self) -> Self {
        self.overlay = true;

        self
    }

    pub fn accelerator(mut self, value: Accelerator) -> Self {
        self.config.accelerator = value;

        self
    }

    /// Prepares `directory` for a new VM whose workspace disk holds `archive`'s files, or none,
    /// then launches it there with its capabilities from `capability_provider`, bound to
    /// `capability_handles`, as a restore unpacks a save
    /// before launching.
    ///
    /// # Assumptions
    /// - `directory` contains no runtime, disks or image files yet.
    ///
    /// # Errors
    /// - As for [`Self::prepare`].
    /// - The guest's RAM can't be created.
    /// - Launch errors, as for `restore`.
    #[instrument(skip_all)]
    pub async fn spawn(
        self,
        archive: Option<&Path>,
        directory: &Path,
        token: i64,
        capability_provider: &CapabilityProvider,
        capability_handles: &CapabilityHandles,
    ) -> Result<Qemu> {
        let directory = tokio::fs::canonicalize(directory)
            .await
            .context("VM directory must exist")?;
        let (disks, platform) = self.prepare(archive, &directory, token).await?;
        let ram = GuestRam::create(self.config.ram_bytes())?;
        let drives = disks.drives(&directory);
        let chains = Chains::boot(disks, &ram);

        let (process, guest) = Process::launch(
            self.config,
            directory,
            drives,
            ram,
            None,
            ChannelPositions::default(),
            token,
            platform,
            capability_provider,
            capability_handles,
        )
        .await?;

        Ok(Qemu {
            process,
            guest,
            chains,
        })
    }

    /// Creates a new VM's disks, named with `token`, its image files and runtime in
    /// `directory`, and returns the disk chains and the image's platform.
    ///
    /// # Errors
    /// - The disk, its metadata, archive or seed cannot be read.
    /// - `qemu-img`, `tar`, `mkfs.ext4` or `debugfs` fail, or file system errors.
    ///
    /// # Steps
    /// 1. Copy the base image into a private qcow2 and build the workspace disk from `archive`,
    ///    or empty without one.
    /// 2. Copy the seed into the VM directory.
    #[instrument(skip_all)]
    async fn prepare(
        &self,
        archive: Option<&Path>,
        directory: &Path,
        token: i64,
    ) -> Result<(DiskChains, String)> {
        let metadata = ImageMetadata::read(&self.disk).await?;
        tokio::fs::create_dir(Runtime::of(directory).path()).await?;
        let disks = DiskFiles::of(directory);
        tokio::fs::create_dir(disks.path()).await?;
        let chains = DiskChains {
            os: vec![DiskFiles::os(token, 1)],
            workspace: vec![DiskFiles::flat_workspace(token, 1)],
        };

        let os = disks.file(&chains.os[0]);
        if self.overlay {
            let input = tokio::fs::canonicalize(&self.disk).await?;
            let input = input.to_str().context("Disk paths are UTF-8")?;
            qemu_img::create_overlay(input, "qcow2", &os).await?;
        } else {
            qemu_img::convert(&self.disk, Some("qcow2"), "qcow2", &os).await?;
        }

        workspace_disk::create(archive, &disks.file(&chains.workspace[0])).await?;

        let image = ImageFiles::of(directory);
        tokio::fs::create_dir(image.path()).await?;
        if let Some(seed) = &self.seed {
            copy_sync(seed, image.seed()).await?;
        }
        sync_file(image.path()).await?;
        sync_file(directory).await?;

        Ok((chains, metadata.platform))
    }
}
