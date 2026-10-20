//! User-facing VM settings and the guest user they imply.
use clap::ValueEnum;
use serde::{Deserialize, Serialize};
use std::fmt;

use crate::{database::Resources, workspace::capabilities::Capabilities};

/// The user the guest image creates, whom haas-agent runs the host's commands as.
pub(super) const GUEST_USER: &str = "haas";

/// The guest user's uid and gid, which own the workspace disk's files.
pub(super) const GUEST_UID: u32 = 1001;
pub(super) const GUEST_GID: u32 = 1001;

pub(super) const WORKSPACE_LABEL: &str = "workspace";

/// Where the guest mounts the workspace disk.
pub(crate) const GUEST_WORKSPACE: &str = "/workspace";

/// The PCI slot on the guest's root bus of the virtio-serial controller that carries the guest
/// agent. QEMU puts it in slot 2 by itself; pinning it keeps it out of the network card's slot,
/// whatever order QEMU's arguments take.
pub(super) const SERIAL_SLOT: u8 = 2;

/// A network card's PCI slot on the guest's root bus and its MAC, fixed whatever order QEMU's
/// arguments take, so a restored guest finds its card where it was saved. Every device before it
/// on the command line has a fixed slot too, since QEMU refuses to start when an auto-assigned
/// device has taken a slot a later device asks for; the virtio disks come after it.
pub(crate) struct Nic {
    pub(crate) slot: u8,
    pub(crate) mac: &'static str,
}

impl Nic {
    /// The `-device` argument for this card on the QEMU network `netdev`.
    pub(crate) fn device(&self, netdev: &str) -> String {
        format!(
            "virtio-net-pci,netdev={netdev},addr={:#x},mac={}",
            self.slot, self.mac
        )
    }
}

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

/// The settings a VM launches with, saved in every checkpoint manifest.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Config {
    #[serde(flatten)]
    pub(super) resources: Resources,
    pub(super) accelerator: Accelerator,
    pub(super) machine: String,
    pub(super) cpu: String,
    /// What the VM is given beyond its base, which a restore launches again.
    pub(super) capabilities: Capabilities,
}

impl Config {
    /// The guest's RAM, in bytes.
    pub(super) fn ram_bytes(&self) -> u64 {
        u64::from(self.resources.memory_mib.get()) << 20
    }
}
