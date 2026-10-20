//! The guest's RAM: a memfd this process creates and QEMU maps shared, so the host reads and
//! writes it directly.
use std::{
    fs::File,
    os::fd::{AsRawFd, OwnedFd},
};

use anyhow::Result;
use rustix::{
    fs::{MemfdFlags, memfd_create},
    io::{FdFlags, fcntl_setfd},
};
use tokio::process::Command;

/// The QEMU object ID of the guest's RAM backend.
const BACKEND: &str = "guest-ram";

/// The guest's RAM, a memfd QEMU maps shared as the guest's memory backend. It lives as long as
/// the QEMU process that maps it.
pub(in super::super) struct GuestRam {
    file: File,
    bytes: u64,
}

impl GuestRam {
    /// All-zero RAM of `bytes`.
    ///
    /// # Errors
    /// - The memfd can't be created or sized.
    pub(in super::super) fn create(bytes: u64) -> Result<Self> {
        let file = File::from(memfd_create("haas-guest-ram", MemfdFlags::CLOEXEC)?);
        file.set_len(bytes)?;

        Ok(Self { file, bytes })
    }

    /// The memfd holding the RAM's contents.
    pub(in super::super) fn file(&self) -> &File {
        &self.file
    }

    pub(in super::super) fn bytes(&self) -> u64 {
        self.bytes
    }

    /// Adds to `command` the arguments that map this RAM as the guest's, through a copy of its
    /// file descriptor that only the child inherits.
    ///
    /// # Errors
    /// - The file descriptor can't be copied.
    pub(super) fn add_to(&self, command: &mut Command) -> Result<()> {
        let inherited = OwnedFd::from(self.file.try_clone()?);
        command.args([
            "-object",
            &format!(
                "memory-backend-file,id={BACKEND},size={},mem-path=/proc/self/fd/{},share=on",
                self.bytes,
                inherited.as_raw_fd()
            ),
            "-machine",
            &format!("memory-backend={BACKEND}"),
        ]);

        // Only the child clears CLOEXEC; other concurrent spawns cannot inherit this FD.
        unsafe {
            command.pre_exec(move || fcntl_setfd(&inherited, FdFlags::empty()).map_err(Into::into));
        }

        Ok(())
    }
}
