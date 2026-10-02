//! Virtual machines behind workspaces. [`qemu`] is the only backend, and workspaces drive it
//! directly; this module holds only what is independent of it: command output, image
//! metadata and durable file helpers. Start at [`qemu::Qemu`].
mod fs;
pub mod qemu;

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::path::Path;

/// Where the guest mounts the workspace disk.
pub(crate) const GUEST_WORKSPACE: &str = "/workspace";

/// The name of an image's metadata file, beside its disk.
pub(crate) const IMAGE_METADATA: &str = "metadata.json";

#[derive(Debug)]
pub struct CommandOutput {
    pub stdout: String,
    pub stderr: String,
    pub exit_code: i32,
}

impl CommandOutput {
    pub fn success(&self) -> bool {
        self.exit_code == 0
    }
}

/// Static guest information stored beside an image's disk as `metadata.json`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ImageMetadata {
    pub platform: String,
}

impl ImageMetadata {
    /// Reads the metadata beside `disk`.
    ///
    /// # Errors
    /// - The file is missing or unreadable, is not valid metadata, or has an empty platform.
    pub async fn read(disk: &Path) -> Result<Self> {
        let path = disk
            .parent()
            .context("Image disk needs a parent directory")?
            .join(IMAGE_METADATA);
        let bytes = tokio::fs::read(&path)
            .await
            .with_context(|| format!("Read image metadata: {}", path.display()))?;
        let metadata: Self = serde_json::from_slice(&bytes).context("Parse image metadata")?;
        ensure!(
            !metadata.platform.is_empty(),
            "Image platform cannot be empty"
        );

        Ok(metadata)
    }
}
