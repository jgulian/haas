use std::path::Path;

use anyhow::{Result, bail};
use async_trait::async_trait;

use crate::workspace::vm::OfflineDisk;

/// Placeholder until QEMU offline disk inspection is implemented.
pub enum QemuOfflineDisk {}

impl QemuOfflineDisk {
    pub(in crate::workspace) async fn open(_checkpoint: &Path) -> Result<Self> {
        bail!("QEMU offline disk access is not implemented yet")
    }
}

#[async_trait]
impl OfflineDisk for QemuOfflineDisk {
    async fn read_file(&self, _path: &Path) -> Result<Vec<u8>> {
        bail!("QEMU offline disk access is not implemented yet")
    }
}
