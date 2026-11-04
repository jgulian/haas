//! What a save is, the short window in which the guest is frozen to take one, and delivering it
//! afterwards.

pub(super) mod migration;

use serde::{Deserialize, Serialize};

use super::{disk::DiskImage, files::FileName, ram::RamImage, spec::QemuSpecification};
use crate::domain::{capabilities::CapabilitiesSave, channel::ChannelPositions};

/// One save: its files, and what launching from them needs.
///
/// Note: Nothing in it depends on an earlier save.
///
/// Note: A restore needs the same `QemuVersion`, and workers register theirs.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct SaveManifest {
    pub(super) disks: [DiskImage; 2],
    pub(super) ram: RamImage,
    /// The device state migration wrote.
    pub(super) devices: FileName,
    /// The image's seed, which the guest has a drive for.
    pub(super) seed: FileName,
    pub(super) spec: QemuSpecification,
    pub(super) qemu: QemuVersion,
    pub(super) platform: String,
    pub(super) channels: ChannelPositions,
    pub(super) capabilities: CapabilitiesSave,
}

impl SaveManifest {
    /// Every file of the save, by its name in the VM's directory.
    pub(super) fn files(&self) -> impl Iterator<Item = &str> {
        self.disks.iter().map(|disk| disk.file.0.as_str()).chain([
            self.ram.file.0.as_str(),
            self.devices.0.as_str(),
            self.seed.0.as_str(),
        ])
    }
}

/// The QEMU a save was taken with.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct QemuVersion {
    major: u32,
    minor: u32,
    micro: u32,
}

/// The last save's images, which the next save copies before the pause and brings up to date in
/// it.
pub(super) struct SaveImages {
    pub(super) disks: [DiskImage; 2],
    pub(super) ram: RamImage,
}
