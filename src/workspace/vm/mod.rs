//! Virtual machines behind workspaces. [`qemu`] is the only backend, and workspaces drive it
//! directly; this module holds only what is independent of it: the [`channel`]s between host
//! and guest, command output, the devices a workspace's VM is given, shell quoting
//! and durable file helpers. Start at
//! [`qemu::Qemu`].
pub mod channel;
mod devices;
mod fs;
pub mod qemu;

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

/// Single-quotes `text` as one word for `sh`.
pub(crate) fn quote(text: &str) -> String {
    format!("'{}'", text.replace('\'', "'\\''"))
}
