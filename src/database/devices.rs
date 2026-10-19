//! What a workspace's VM is given: its size, its GPUs and its capabilities. Fixed when the
//! workspace is created and stored with it. It imports only [`crate::workspace::capabilities`].

#[cfg(test)]
mod tests;

use std::num::{NonZeroU16, NonZeroU32};

use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use crate::workspace::capabilities::Capabilities;

/// How large a VM is.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Resources {
    pub cpus: NonZeroU16,
    pub memory_mib: NonZeroU32,
}

impl Default for Resources {
    /// The size a workspace gets when its creator names none.
    fn default() -> Self {
        Self {
            cpus: NonZeroU16::MIN,
            memory_mib: NonZeroU32::new(4096).unwrap(),
        }
    }
}

/// GPUs of one kind passed through to the workspace's guest.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct Gpu {
    /// The GPU model, such as `nvidia-l4`.
    pub kind: String,
    /// How many.
    #[schema(value_type = u16, minimum = 1)]
    pub count: NonZeroU16,
}

/// Every device setting of a workspace's VM, stored on its row.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeviceConfig {
    pub resources: Resources,
    pub gpu: Option<Gpu>,
    pub capabilities: Capabilities,
}
