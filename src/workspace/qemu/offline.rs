use std::{
    ffi::OsString,
    os::unix::ffi::{OsStrExt, OsStringExt},
    path::{Path, PathBuf},
    process::Output,
};

use anyhow::{Context, Result, bail, ensure};
use async_trait::async_trait;
use tokio::{process::Command, time::timeout};

use super::OP_TIMEOUT;
use crate::workspace::{
    OfflineDisk, OfflineFile,
    layout::{CheckpointKind, SlotFiles, disk_format},
};

/// Reads a checkpoint slot's workspace disk in place with debugfs.
pub struct QemuOfflineDisk {
    raw: PathBuf,
}

impl QemuOfflineDisk {
    /// Opens a hibernation's workspace disk, which hibernation flattens into one raw image.
    pub(super) async fn open(slot: &SlotFiles) -> Result<Self> {
        let header = slot.header().await?;
        let raw = match header.disks.workspace.as_slice() {
            [raw] if header.kind == CheckpointKind::Hibernate && disk_format(raw) == "raw" => raw,
            _ => bail!("Only a hibernation's flat workspace disk is readable offline"),
        };

        Ok(Self {
            raw: slot.disks().file(raw),
        })
    }

    /// Catastrophic mode opens read-only without loading allocation bitmaps, which reads
    /// never need.
    async fn debugfs(&self, command: &str, path: &Path) -> Result<Output> {
        let mut request = OsString::from(format!("{command} "));
        request.push(debugfs_path(path)?);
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

#[async_trait]
impl OfflineDisk for QemuOfflineDisk {
    async fn read_file(&self, path: &Path) -> Result<OfflineFile> {
        let stat = self.debugfs("stat", path).await?;
        let stat_stdout = String::from_utf8_lossy(&stat.stdout);
        let Some(kind) = stat_stdout
            .split_once("Type: ")
            .and_then(|(_, rest)| rest.split_whitespace().next())
        else {
            let error = debugfs_errors(&stat.stderr);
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
        let error = debugfs_errors(&contents.stderr);
        ensure!(error.is_empty(), "debugfs cat {}: {error}", path.display());

        Ok(OfflineFile::Regular(contents.stdout))
    }
}

/// debugfs splits requests on whitespace and lines; inside quotes, "" is a literal quote.
pub(super) fn debugfs_path(path: &Path) -> Result<OsString> {
    let bytes = path.as_os_str().as_bytes();
    ensure!(
        !bytes.contains(&b'\n') && !bytes.contains(&0),
        "debugfs cannot address paths containing newlines or NUL: {}",
        path.display()
    );
    let mut quoted = vec![b'"'];
    for byte in bytes {
        if *byte == b'"' {
            quoted.push(b'"');
        }
        quoted.push(*byte);
    }
    quoted.push(b'"');

    Ok(OsString::from_vec(quoted))
}

/// debugfs reports failures on stderr with exit status 0, after its banner and mode notice.
pub(super) fn debugfs_errors(stderr: &[u8]) -> String {
    String::from_utf8_lossy(stderr)
        .lines()
        .filter(|line| !line.starts_with("debugfs ") && !line.contains("catastrophic mode"))
        .collect::<Vec<_>>()
        .join("\n")
}
