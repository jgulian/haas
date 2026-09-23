use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

use super::Accelerator;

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
    pub(super) async fn resolve(mut self) -> Result<Self> {
        validate(&self)?;
        if let Some(key) = &self.ssh.identity_file {
            self.ssh.identity_file = Some(tokio::fs::canonicalize(key).await?);
        }

        Ok(self)
    }
}

pub(super) fn validate(config: &Config) -> Result<()> {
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
