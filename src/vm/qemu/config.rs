//! User-facing VM settings and the guest user they imply.
use anyhow::{Result, ensure};
use clap::ValueEnum;
use serde::{Deserialize, Serialize};
use std::fmt;

/// The user the guest image creates, whom the host logs in as over SSH.
pub(super) const GUEST_USER: &str = "haas";

/// The guest user's uid and gid, which own the workspace disk's files.
pub(super) const GUEST_UID: u32 = 1001;
pub(super) const GUEST_GID: u32 = 1001;

/// The PCI slot on the guest's root bus of the virtio-serial controller that carries the guest
/// agent. QEMU puts it in slot 2 by itself; pinning it keeps it out of the network cards' slots,
/// whatever order QEMU's arguments take.
pub(super) const SERIAL_SLOT: u8 = 2;

/// A network card's PCI slot on the guest's root bus and its MAC. The guest names its cards in
/// slot order, so fixing both keeps `eth0` and `eth1` apart whatever order QEMU's arguments
/// take. Every device before them on the command line has a fixed slot too, since QEMU refuses
/// to start when an auto-assigned device has taken a slot a later device asks for; the virtio
/// disks come after them.
pub(super) struct Nic {
    pub(super) slot: u8,
    pub(super) mac: &'static str,
}

/// `eth0`: QEMU's restricted network, which carries only SSH from the host.
pub(super) const CHANNEL_NIC: Nic = Nic {
    slot: 3,
    mac: "52:54:00:12:34:56",
};

/// `eth1`: the data network, through this host's relay.
pub(super) const DATA_NIC: Nic = Nic {
    slot: 4,
    mac: "52:54:00:12:34:57",
};

impl Nic {
    /// The `-device` argument for this card on the QEMU network `netdev`.
    pub(super) fn device(&self, netdev: &str) -> String {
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
    pub(super) memory_mib: u32,
    pub(super) cpus: u16,
    pub(super) accelerator: Accelerator,
    pub(super) machine: String,
    pub(super) cpu: String,
}

impl Config {
    /// # Errors
    /// - Zero memory or CPUs.
    pub(super) fn validate(&self) -> Result<()> {
        ensure!(
            self.memory_mib > 0 && self.cpus > 0,
            "memory and CPU count must be positive"
        );

        Ok(())
    }
}
