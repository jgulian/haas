//! The guest's RAM as a shared memfd, finding the pages that changed since the last save, and the
//! image each save keeps of it.

use std::{
    fs::File,
    os::fd::{AsRawFd, OwnedFd},
    path::PathBuf,
};

use rustix::fs::{MemfdFlags, memfd_create};

use super::command::FdTable;
use crate::domain::Fault;

/// The guest's RAM, a memfd QEMU maps shared.
pub(super) struct GuestRam {
    memfd: File,
    bytes: u64,
}

impl GuestRam {
    pub(super) fn create(bytes: u64) -> Result<GuestRam, Fault> {
        let memfd = File::from(
            memfd_create(MEMFD, MemfdFlags::CLOEXEC)
                .map_err(|_| Fault::Domain("memfd: Making the guest's RAM failed"))?,
        );
        memfd
            .set_len(bytes)
            .map_err(|_| Fault::Domain("memfd: Sizing the guest's RAM failed"))?;

        Ok(GuestRam { memfd, bytes })
    }

    pub(super) fn backend(&self, fds: &mut FdTable) -> Vec<String> {
        let memfd = OwnedFd::from(self.memfd.try_clone().expect("The memfd can be duplicated"));
        let fd = fds.add(memfd);

        vec![
            "-object".into(),
            format!(
                "memory-backend-file,id={BACKEND},size={},mem-path=/proc/self/fd/{fd},share=on",
                self.bytes
            ),
            "-machine".into(),
            format!("memory-backend={BACKEND}"),
        ]
    }

    pub(super) fn path(&self) -> PathBuf {
        format!("/proc/self/fd/{}", self.memfd.as_raw_fd()).into()
    }
}

/// The memfd's name, which shows in `/proc`.
const MEMFD: &str = "haas-guest-ram";

/// QEMU's ID for the RAM's memory backend.
const BACKEND: &str = "guest-ram";
