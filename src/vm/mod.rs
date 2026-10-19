//! Virtual machines behind workspaces. [`qemu`] is the only backend, and workspaces drive it
//! directly; this module holds only what is independent of it: the [`channel`]s between host
//! and guest, command output, host usage, the devices a workspace's VM is given, shell quoting
//! and durable file helpers. Start at
//! [`qemu::Qemu`].
pub mod channel;
mod devices;
mod fs;
pub mod qemu;

use serde::{Deserialize, Serialize};

pub use devices::{DeviceConfig, Gpu, Resources};

/// Where the guest mounts the workspace disk.
pub(crate) const GUEST_WORKSPACE: &str = "/workspace";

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

/// Single-quotes `text` as one word for `sh`.
pub(crate) fn quote(text: &str) -> String {
    format!("'{}'", text.replace('\'', "'\\''"))
}
