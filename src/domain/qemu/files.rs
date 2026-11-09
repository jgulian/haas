//! Where each of a VM's files lives, how new ones are named so they never collide, and removing
//! the ones no save names.

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use super::save::SaveManifest;
use crate::domain::{DomainFault, disk::copy_file};

/// Where a VM's files live, and names for new ones.
///
/// Note: Every new name carries the holder's fence, so holders sharing a directory never collide.
pub(super) struct VmFiles {
    root: PathBuf,
    fence: u64,
    next: u64,
}

impl VmFiles {
    pub(super) fn open(root: PathBuf, fence: u64) -> VmFiles {
        VmFiles {
            root,
            fence,
            next: 0,
        }
    }

    pub(super) fn new_file(&mut self, kind: FileKind) -> FileName {
        FileName(self.new_name(kind.prefix()))
    }

    pub(super) fn path(&self, name: &FileName) -> PathBuf {
        self.root.join(&name.0)
    }

    /// A new file of `kind` holding what the file at `from` holds: a reflink where the file
    /// system allows, and otherwise a copy that keeps its holes.
    pub(super) async fn copy(
        &mut self,
        from: &Path,
        kind: FileKind,
    ) -> Result<FileName, DomainFault> {
        let to = self.new_file(kind);
        let (source, target) = (from.to_path_buf(), self.path(&to));
        tokio::task::spawn_blocking(move || copy_file(&source, &target))
            .await
            .expect("Copying a file doesn't panic")?;

        Ok(to)
    }

    pub(super) fn logs(&mut self) -> Logs {
        let qemu = self.new_name("qemu");
        let console = self.new_name("console");

        Logs {
            qemu: self.root.join(format!("{qemu}.log")),
            console: self.root.join(format!("{console}.log")),
        }
    }

    /// A name no other file of this holder's has.
    fn new_name(&mut self, prefix: &str) -> String {
        let next = self.next;
        self.next += 1;

        format!("{prefix}-{}-{next}", self.fence)
    }

    pub(super) async fn remove_unused(&self, keep: &SaveManifest) -> Result<(), DomainFault> {
        unimplemented!()
    }
}

/// A file in a VM's directory, by its name there.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct FileName(pub(super) String);

/// What a new file holds.
pub(super) enum FileKind {
    LiveDisk,
    DiskDiff,
    DiskImage,
    RamDiff,
    RamImage,
    DeviceState,
}

impl FileKind {
    fn prefix(&self) -> &'static str {
        match self {
            FileKind::LiveDisk => "disk",
            FileKind::DiskDiff => "disk-diff",
            FileKind::DiskImage => "disk-image",
            FileKind::RamDiff => "ram-diff",
            FileKind::RamImage => "ram-image",
            FileKind::DeviceState => "devices",
        }
    }
}

/// Where QEMU and the guest's console write their logs.
pub(super) struct Logs {
    /// QEMU's stderr.
    pub(super) qemu: PathBuf,
    /// The guest's serial port, where its kernel and init write.
    pub(super) console: PathBuf,
}
