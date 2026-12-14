//! What a VM is given, as values saved with every save.

use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use domain::Resources;

/// What a VM is given. It's saved with every save.
///
/// Note: The base devices aren't in it, since every VM has them.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct QemuSpecification {
    pub(super) image: PathBuf,
    pub(super) resources: Resources,
    pub(super) accelerator: String,
    pub(super) machine: String,
    pub(super) cpu: String,
}

impl QemuSpecification {
    /// q35 on KVM.
    pub fn new(image: PathBuf, resources: Resources) -> QemuSpecification {
        QemuSpecification {
            image,
            resources,
            accelerator: "kvm".into(),
            machine: "q35".into(),
            cpu: "host".into(),
        }
    }

    pub(super) fn ram_bytes(&self) -> u64 {
        u64::from(self.resources.memory_mib.get()) * 1024 * 1024
    }
}
