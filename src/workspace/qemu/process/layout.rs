//! Where QEMU's files live inside a VM directory.
//!
//! ```text
//! <VM directory>/                   chosen by the caller; successive VMs of one workspace may
//!                                   share it, since every disk file they create carries a token
//!   runtime/                        Runtime: the live VM's working directory, never saved
//!   logs/                           Logs: every QEMU process's logs, kept across relaunches
//!     qemu-<n>.log                  QEMU's stderr, from the n-th process started here
//!     serial-<n>.log                the guest's serial console, from the same process
//!
//! /tmp/haas-qmp-XXXXXX/             per QEMU process, removed with it
//!   qmp.sock
//!   qga.sock
//! ```
#[cfg(test)]
mod tests;

use std::path::{Path, PathBuf};

use anyhow::Result;

const LOG_DIRECTORY: &str = "logs";

/// The live VM's host keys inside `runtime/`.
pub(in super::super) struct Runtime {
    path: PathBuf,
}

impl Runtime {
    pub(in super::super) fn of(directory: &Path) -> Self {
        Self {
            path: directory.join("runtime"),
        }
    }

    pub(in super::super) fn path(&self) -> &Path {
        &self.path
    }
}

/// Every QEMU process's logs inside `logs/`, numbered in the order the processes started. A
/// restore replaces `runtime/` but never this, so a VM that died leaves its logs for whoever
/// looks next.
pub(super) struct Logs {
    path: PathBuf,
}

impl Logs {
    pub(super) fn of(directory: &Path) -> Self {
        Self {
            path: directory.join(LOG_DIRECTORY),
        }
    }

    /// QEMU's stderr, from process `number`.
    pub(super) fn qemu(&self, number: u64) -> PathBuf {
        self.path.join(format!("qemu-{number}.log"))
    }

    /// The guest's serial console, from process `number`.
    pub(super) fn serial(&self, number: u64) -> PathBuf {
        self.path.join(format!("serial-{number}.log"))
    }

    /// Creates the directory if needed and returns a number above every existing log's, so a
    /// new process never overwrites an earlier one's logs.
    ///
    /// # Errors
    /// - The directory can't be created or listed.
    pub(super) fn next_number(&self) -> Result<u64> {
        std::fs::create_dir_all(&self.path)?;
        let mut highest = 0;
        for entry in std::fs::read_dir(&self.path)? {
            let number = entry?
                .file_name()
                .to_str()
                .and_then(|name| name.strip_suffix(".log"))
                .and_then(|stem| stem.rsplit_once('-'))
                .and_then(|(_, number)| number.parse().ok());
            highest = highest.max(number.unwrap_or(0));
        }

        Ok(highest + 1)
    }
}
