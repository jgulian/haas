use anyhow::{Context, Result};
use std::path::{Path, PathBuf};
use tokio::process::Command;

use super::{
    Accelerator, Config, IcountConfig, Qemu, RuntimeDirectory, SshConfig, TapConfig, checked,
    launch, validate,
};

#[derive(Clone, Debug)]
pub struct QemuBuilder {
    config: Config,
    disk: Option<PathBuf>,
    seed: Option<PathBuf>,
}

impl Default for QemuBuilder {
    fn default() -> Self {
        Self {
            config: Config {
                memory_mib: 2048,
                cpus: 2,
                ssh: SshConfig::default(),
                icount: None,
                accelerator: Accelerator::Kvm,
                machine: "q35".into(),
                cpu: "qemu64".into(),
                tap: None,
            },
            disk: None,
            seed: None,
        }
    }
}

impl QemuBuilder {
    pub(crate) fn disk_path(&self) -> Result<&Path> {
        self.disk.as_deref().context("disk is required")
    }

    pub fn memory_mib(mut self, value: u32) -> Self {
        self.config.memory_mib = value;

        self
    }

    pub fn cpus(mut self, value: u16) -> Self {
        self.config.cpus = value;

        self
    }

    /// Input qcow2 is flattened into a private writable disk, never modified.
    pub fn disk(mut self, value: impl AsRef<Path>) -> Self {
        self.disk = Some(value.as_ref().into());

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

    /// Instruction counting requires software emulation; selects TCG automatically.
    pub fn icount(mut self, value: IcountConfig) -> Self {
        self.config.icount = Some(value);
        self.config.accelerator = Accelerator::Tcg;

        self
    }

    pub fn accelerator(mut self, value: Accelerator) -> Self {
        self.config.accelerator = value;

        self
    }

    /// Attach an externally managed TAP as a second NIC; SSH keeps its user NIC.
    pub fn tap(mut self, config: TapConfig) -> Self {
        self.config.tap = Some(config);

        self
    }

    /// The caller owns storage: parent must exist, target must be new, and files are retained.
    pub async fn spawn(self, work_dir: impl AsRef<Path>) -> Result<Qemu> {
        validate(&self.config)?;

        let disk = self.disk.context("disk is required")?;
        let work = RuntimeDirectory::create(work_dir.as_ref())?;

        checked(
            Command::new("qemu-img")
                .args(["convert", "-f", "qcow2", "-O", "qcow2"])
                .arg(&disk)
                .arg(work.path().join("disk.qcow2")),
        )
        .await?;

        if let Some(seed) = self.seed {
            tokio::fs::copy(seed, work.path().join("seed.img")).await?;
        }

        launch(self.config, work, None).await
    }
}
