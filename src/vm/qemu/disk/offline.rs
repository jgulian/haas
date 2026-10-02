//! Reading files from a saved workspace disk without starting QEMU.
use std::{
    ffi::OsString,
    path::{Path, PathBuf},
    process::Output,
};

use anyhow::{Context, Result, bail, ensure};
use tokio::{process::Command, time::timeout};

use super::{super::host::OP_TIMEOUT, debugfs};

/// A guest path as stored in a save.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OfflineFile {
    Regular(Vec<u8>),
    Directory,
    Missing,
}

/// Reads a hibernation's flat raw workspace disk in place with `debugfs`, without starting
/// QEMU. Not used by the workspace service yet; it is kept for reading a saved workspace's
/// files without restoring it.
pub struct OfflineDisk {
    raw: PathBuf,
}

impl OfflineDisk {
    pub(crate) fn new(raw: PathBuf) -> Self {
        Self { raw }
    }

    /// Reads a regular file, or notes a directory or missing path, at `path` inside the
    /// workspace filesystem: `/value` is the guest's `/workspace/value`.
    ///
    /// # Errors
    /// - `debugfs` is missing, fails or times out, or `path` is neither a regular file nor a
    ///   directory.
    pub async fn read_file(&self, path: &Path) -> Result<OfflineFile> {
        let stat = self.debugfs("stat", path).await?;
        let stat_stdout = String::from_utf8_lossy(&stat.stdout);
        let Some(kind) = stat_stdout
            .split_once("Type: ")
            .and_then(|(_, rest)| rest.split_whitespace().next())
        else {
            let error = debugfs::errors(&stat.stderr);
            if error.contains("File not found by ext2_lookup") {
                return Ok(OfflineFile::Missing);
            }
            bail!("debugfs stat {}: {error}", path.display());
        };
        match kind {
            "directory" => return Ok(OfflineFile::Directory),
            "regular" => {}
            other => bail!(
                "Offline file access supports regular files and directories; {} is a {other}",
                path.display()
            ),
        }

        let contents = self.debugfs("cat", path).await?;
        let error = debugfs::errors(&contents.stderr);
        ensure!(error.is_empty(), "debugfs cat {}: {error}", path.display());

        Ok(OfflineFile::Regular(contents.stdout))
    }

    /// Catastrophic mode opens read-only without loading allocation bitmaps, which reads
    /// never need.
    async fn debugfs(&self, command: &str, path: &Path) -> Result<Output> {
        let mut request = OsString::from(format!("{command} "));
        request.push(debugfs::quote_path(path)?);
        let output = timeout(
            OP_TIMEOUT,
            Command::new("debugfs")
                .arg("-c")
                .arg("-R")
                .arg(&request)
                .arg(&self.raw)
                .kill_on_drop(true)
                .output(),
        )
        .await
        .context("debugfs timed out")?
        .context("Run debugfs; offline checkpoint access requires debugfs (e2fsprogs) on PATH")?;
        ensure!(
            output.status.success(),
            "debugfs {command} {}: {}",
            path.display(),
            String::from_utf8_lossy(&output.stderr)
        );

        Ok(output)
    }
}
