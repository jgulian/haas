//! User-facing VM settings and the guest user they imply.
use anyhow::{Result, ensure};
use clap::ValueEnum;
use serde::{Deserialize, Serialize};
use std::{fmt, path::PathBuf};

/// The SSH user's uid and gid, which own the workspace disk's files.
pub(super) const GUEST_UID: u32 = 1001;
pub(super) const GUEST_GID: u32 = 1001;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ValueEnum)]
#[serde(rename_all = "lowercase")]
pub enum Accelerator {
    Kvm,
    Tcg,
}

impl Accelerator {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Kvm => "kvm",
            Self::Tcg => "tcg",
        }
    }
}

impl fmt::Display for Accelerator {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SshConfig {
    pub user: String,
    pub identity_file: Option<PathBuf>,
}

impl Default for SshConfig {
    fn default() -> Self {
        Self {
            user: "haas".into(),
            identity_file: None,
        }
    }
}

/// The settings a VM launches with, saved in every checkpoint manifest.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Config {
    pub(super) memory_mib: u32,
    pub(super) cpus: u16,
    pub(super) ssh: SshConfig,
    pub(super) accelerator: Accelerator,
    pub(super) machine: String,
    pub(super) cpu: String,
    #[serde(default)]
    pub(super) socket_network: bool,
}

impl Config {
    /// Validates, then fixes the identity path used for this launch.
    ///
    /// # Errors
    /// - Zero memory or CPUs, an SSH user that is not `[A-Za-z0-9_-]+`, or an identity
    ///   file that cannot be canonicalized.
    pub(super) async fn resolve(mut self) -> Result<Self> {
        validate(&self)?;
        if let Some(key) = &self.ssh.identity_file {
            self.ssh.identity_file = Some(tokio::fs::canonicalize(key).await?);
        }

        Ok(self)
    }
}

fn validate(config: &Config) -> Result<()> {
    ensure!(
        config.memory_mib > 0 && config.cpus > 0,
        "memory and CPU count must be positive"
    );
    ensure!(
        !config.ssh.user.is_empty()
            && config
                .ssh
                .user
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || "_-".contains(c)),
        "invalid SSH user"
    );

    Ok(())
}
