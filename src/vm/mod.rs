//! Virtual machines behind workspaces. [`qemu`] is the only backend, and workspaces drive it
//! directly; this module holds only what is independent of it: command output, host usage,
//! image metadata, the devices a workspace's VM is given, and durable file helpers. Start at
//! [`qemu::Qemu`].
mod devices;
mod fs;
pub mod qemu;

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::path::Path;

pub use devices::{DeviceConfig, Gpu, Resources};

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

/// What a VM has used on the host, measured from outside the guest for the whole VM.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(deny_unknown_fields)]
#[schema(as = VmUsage)]
pub struct Usage {
    /// CPU time of the VM's process, its virtual CPUs included.
    pub cpu_ms: u64,
    /// How long some of the VM's work waited for a host CPU.
    pub cpu_stall_ms: u64,
    /// How long some of the VM's work waited on host memory reclaim.
    pub memory_stall_ms: u64,
    /// How long some of the VM's work waited on host IO.
    pub io_stall_ms: u64,
    /// The most resident memory the VM's process held at once.
    pub memory_peak_bytes: u64,
}

impl Usage {
    /// `self` followed by `later`, measured on a later process of the same VM: times add, and
    /// the peak is the higher one.
    pub fn then(self, later: Usage) -> Usage {
        Usage {
            cpu_ms: self.cpu_ms + later.cpu_ms,
            cpu_stall_ms: self.cpu_stall_ms + later.cpu_stall_ms,
            memory_stall_ms: self.memory_stall_ms + later.memory_stall_ms,
            io_stall_ms: self.io_stall_ms + later.io_stall_ms,
            memory_peak_bytes: self.memory_peak_bytes.max(later.memory_peak_bytes),
        }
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
