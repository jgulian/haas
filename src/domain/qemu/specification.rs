//! What a VM is given, as values saved with every save, and the PCI slot each device always sits
//! in.

use std::{
    collections::HashMap,
    num::{NonZeroU16, NonZeroU32},
    os::fd::OwnedFd,
    path::PathBuf,
    time::SystemTime,
};

use serde::{Deserialize, Serialize};

use crate::domain::{Capability, DomainSpecification, capabilities::Capabilities};

pub(crate) struct QemuSpecification {
    pub(super) settings: QemuSettings,
    pub(super) at: Option<SystemTime>,
    pub(super) capabilities: Capabilities,
}

impl QemuSpecification {
    /// q35 on KVM.
    pub(crate) fn new(
        image: PathBuf,
        archive: Option<PathBuf>,
        resources: Resources,
    ) -> QemuSpecification {
        QemuSpecification {
            settings: QemuSettings {
                image,
                archive,
                resources,
                accelerator: "kvm".into(),
                machine: "q35".into(),
                cpu: "host".into(),
                devices: Vec::new(),
            },
            at: None,
            capabilities: Capabilities::new(),
        }
    }
}

impl DomainSpecification for QemuSpecification {
    fn set_time(&mut self, at: SystemTime) {
        self.at = Some(at);
    }

    fn add_capability(&mut self, capability: impl Capability) {
        self.capabilities.add(capability);
    }
}

/// What a VM is given. It's saved with every save.
///
/// Note: The base devices aren't in it, since every VM has them.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct QemuSettings {
    pub(super) image: PathBuf,
    pub(super) archive: Option<PathBuf>,
    pub(super) resources: Resources,
    pub(super) accelerator: String,
    pub(super) machine: String,
    pub(super) cpu: String,
    /// For the caller's capabilities.
    devices: Vec<Device>,
}

impl QemuSettings {
    /// The one place devices are added.
    pub(super) fn add(&mut self, devices: Vec<Device>) {
        self.devices.extend(devices);
    }

    pub(super) fn ram_bytes(&self) -> u64 {
        u64::from(self.resources.memory_mib.get()) * 1024 * 1024
    }

    pub(super) fn disk_bytes(&self) -> u64 {
        u64::from(self.resources.disk_gib.get()) * 1024 * 1024 * 1024
    }
}

/// How large a VM is.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub(crate) struct Resources {
    pub(crate) cpus: NonZeroU16,
    pub(crate) memory_mib: NonZeroU32,
    /// The workspace disk's size.
    pub(crate) disk_gib: NonZeroU32,
}

/// One QEMU `-device` a capability adds, at a fixed PCI slot.
///
/// Note: Its backend is the `-netdev`, `-chardev` or `-blockdev` it plugs into.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) enum Device {
    VirtioNet {
        slot: PciSlot,
        mac: String,
        backend: BackendId,
    },
}

impl Device {
    pub(super) fn options(&self, backends: &DeviceBackends) -> Vec<String> {
        unimplemented!()
    }
}

/// The PCI slot a device always sits in.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct PciSlot(u8);

/// Which of a launch's host ends a device plugs into.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub(super) struct BackendId(String);

/// The host ends one launch hands to devices.
///
/// Note: It's apart from the spec, since an fd can't be saved.
#[derive(Default)]
pub(super) struct DeviceBackends {
    fds: HashMap<BackendId, OwnedFd>,
}

impl DeviceBackends {
    pub(super) fn insert(&mut self, id: BackendId, fd: OwnedFd) {
        unimplemented!()
    }
}
