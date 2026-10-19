//! Reading a saved workspace disk without starting QEMU, through e2fsprogs' `debugfs`.
#[cfg(test)]
mod tests;

use std::{
    ffi::OsString,
    path::{Path, PathBuf},
    process::{Output, Stdio},
};

use anyhow::{Context, Result, bail, ensure};
use tokio::{io::AsyncWriteExt, process::Command, time::timeout};

use super::{
    super::{
        config::{GUEST_GID, GUEST_UID},
        host::OP_TIMEOUT,
    },
    debugfs,
};

/// Inode flags that leave access to the mode bits alone: extents, a hashed directory, a huge
/// file, inline data and no access times.
const ORDINARY_FLAGS: u32 = 0x8_0000 | 0x1000 | 0x4_0000 | 0x1000_0000 | 0x80;

/// What an inode is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum InodeKind {
    Regular,
    Directory,
    Symlink,
    /// A FIFO, socket or device.
    Other,
}

/// What the guest user wants to do with an inode.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Access {
    Read,
    Write,
    /// Look up names in a directory.
    Search,
}

/// One inode of a saved workspace disk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Inode {
    pub kind: InodeKind,
    /// The permission bits, setuid, setgid and sticky included.
    pub mode: u32,
    pub uid: u32,
    pub gid: u32,
    pub size: u64,
    /// No flag beyond [`ORDINARY_FLAGS`] and no extended attribute, so nothing but its mode
    /// decides who may use it.
    pub ordinary: bool,
}

impl Inode {
    /// Whether the guest user may `access` the inode, as its mode says: `None` when that turns
    /// on whether the user is in the inode's group, which only the guest knows.
    pub(crate) fn allows(&self, access: Access) -> Option<bool> {
        let bit = match access {
            Access::Read => 4,
            Access::Write => 2,
            Access::Search => 1,
        };
        let granted = |shift: u32| self.mode >> shift & bit != 0;
        if self.uid == GUEST_UID {
            return Some(granted(6));
        }
        if self.gid == GUEST_GID {
            return Some(granted(3));
        }

        (granted(3) == granted(0)).then_some(granted(0))
    }

    /// Reads one `stat` report.
    ///
    /// ```text
    /// Inode: 13   Type: directory    Mode:  0775   Flags: 0x80000
    /// Generation: 0    Version: 0x00000000:00000000
    /// User:  1001   Group:  1001   Project:     0   Size: 4096
    /// File ACL: 0
    /// ...
    /// ```
    fn parse(report: &str) -> Result<Self> {
        let line = |start: &str| {
            report
                .lines()
                .find(|line| line.starts_with(start))
                .with_context(|| format!("debugfs stat has no {start} line"))
        };
        let value = |line: &'_ str, name: &str| -> Result<String> {
            line.split_once(name)
                .and_then(|(_, rest)| rest.split_whitespace().next())
                .map(str::to_owned)
                .with_context(|| format!("debugfs stat has no {name}"))
        };
        let header = line("Inode:")?;
        let owners = line("User:")?;
        let kind = header
            .split_once("Type:")
            .and_then(|(_, rest)| rest.split_once("Mode:"))
            .context("debugfs stat has no type")?
            .0
            .trim();
        let flags = u32::from_str_radix(value(header, "Flags: 0x")?.as_str(), 16)?;

        Ok(Self {
            kind: match kind {
                "regular" => InodeKind::Regular,
                "directory" => InodeKind::Directory,
                "symlink" => InodeKind::Symlink,
                _ => InodeKind::Other,
            },
            mode: u32::from_str_radix(&value(header, "Mode:")?, 8)?,
            uid: value(owners, "User:")?.parse()?,
            gid: value(owners, "Group:")?.parse()?,
            size: value(owners, "Size:")?.parse()?,
            ordinary: flags & !ORDINARY_FLAGS == 0
                && value(line("File ACL:")?, "File ACL:")? == "0"
                && !report.contains("Extended attributes:"),
        })
    }
}

/// What a disk has left for the guest user, outside the blocks reserved for root.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct FreeSpace {
    pub bytes: u64,
    pub inodes: u64,
}

impl FreeSpace {
    /// Reads `stats -h`.
    fn parse(report: &str) -> Result<Self> {
        let number = |name: &str| -> Result<u64> {
            report
                .lines()
                .find_map(|line| line.strip_prefix(name))
                .with_context(|| format!("debugfs stats has no {name}"))?
                .trim()
                .parse()
                .with_context(|| format!("debugfs stats has a bad {name}"))
        };
        let blocks = number("Free blocks:")?.saturating_sub(number("Reserved block count:")?);

        Ok(Self {
            bytes: blocks * number("Block size:")?,
            inodes: number("Free inodes:")?,
        })
    }
}

/// A hibernation's flat raw workspace disk, read in place with `debugfs` without starting
/// QEMU. Paths are lists of names below the disk's root, which the guest mounts at
/// `/workspace`.
///
/// # Assumptions
/// - Nothing writes the disk while it is read.
pub(crate) struct OfflineDisk {
    raw: PathBuf,
}

impl OfflineDisk {
    pub(crate) fn new(raw: PathBuf) -> Self {
        Self { raw }
    }

    /// The inodes on the way to `path`: the root's, then one per name of `path` until a name
    /// is missing. `debugfs` follows a symbolic link on the way, so inodes past one that isn't
    /// a directory say nothing about the guest's view.
    ///
    /// # Assumptions
    /// - No name is empty or holds `/`, a newline or NUL.
    ///
    /// # Errors
    /// - `debugfs` is missing, fails or times out, or the disk can't be opened.
    pub(crate) async fn walk(&self, path: &[String]) -> Result<Vec<Inode>> {
        let mut script = Vec::new();
        for end in 0..=path.len() {
            let prefix = format!("/{}", path[..end].join("/"));
            script.extend_from_slice(b"stat ");
            script.extend_from_slice(debugfs::quote_path(Path::new(&prefix))?.as_encoded_bytes());
            script.push(b'\n');
        }
        let output = self.run(&["-f", "-"], Some(&script)).await?;
        let stdout = String::from_utf8_lossy(&output.stdout);

        // `debugfs` echoes each command before its report; a missing name gets no report.
        let mut inodes = Vec::new();
        for report in stdout.split("debugfs: stat ").skip(1) {
            let Some((_, report)) = report.split_once('\n') else {
                break;
            };
            if report.trim().is_empty() {
                break;
            }
            inodes.push(Inode::parse(report)?);
        }
        if inodes.is_empty() {
            bail!(
                "debugfs could not read the disk's root: {}",
                debugfs::errors(&output.stderr)
            );
        }

        Ok(inodes)
    }

    /// How much space and how many inodes the guest user could still use.
    ///
    /// # Errors
    /// - `debugfs` is missing, fails or times out, or the disk can't be opened.
    pub(crate) async fn free_space(&self) -> Result<FreeSpace> {
        let output = self.run(&["-R", "stats -h"], None).await?;

        FreeSpace::parse(&String::from_utf8_lossy(&output.stdout)).with_context(|| {
            format!(
                "Read the disk's free space: {}",
                debugfs::errors(&output.stderr)
            )
        })
    }

    /// Copies the regular file at `path`, `size` bytes long, to the host file `destination`.
    ///
    /// # Assumptions
    /// - `path` names a regular file of `size` bytes, as [`Self::walk`] found it.
    ///
    /// # Errors
    /// - `debugfs` is missing, fails or times out, or doesn't copy `size` bytes.
    pub(crate) async fn copy_out(
        &self,
        path: &[String],
        size: u64,
        destination: &Path,
    ) -> Result<()> {
        let mut request = OsString::from("dump ");
        request.push(debugfs::quote_path(Path::new(&format!(
            "/{}",
            path.join("/")
        )))?);
        request.push(" ");
        request.push(debugfs::quote_path(destination)?);
        let output = self.run(&[OsString::from("-R"), request], None).await?;
        let copied = tokio::fs::metadata(destination)
            .await
            .map(|file| file.len());
        ensure!(
            copied.as_ref().is_ok_and(|copied| *copied == size),
            "debugfs copied {copied:?} of {size} bytes: {}",
            debugfs::errors(&output.stderr)
        );

        Ok(())
    }

    /// Runs `debugfs` read-only on the disk with `arguments`, feeding it `input`. Catastrophic
    /// mode skips the allocation bitmaps, which reading never needs.
    async fn run(
        &self,
        arguments: &[impl AsRef<std::ffi::OsStr>],
        input: Option<&[u8]>,
    ) -> Result<Output> {
        let mut child = Command::new("debugfs")
            .arg("-c")
            .args(arguments)
            .arg(&self.raw)
            .stdin(if input.is_some() {
                Stdio::piped()
            } else {
                Stdio::null()
            })
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .context("Run debugfs; offline disk access requires debugfs (e2fsprogs) on PATH")?;
        if let Some(input) = input {
            let mut stdin = child.stdin.take().context("debugfs has a stdin")?;
            stdin.write_all(input).await?;
        }
        let output = timeout(OP_TIMEOUT, child.wait_with_output())
            .await
            .context("debugfs timed out")??;
        ensure!(
            output.status.success(),
            "debugfs failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );

        Ok(output)
    }
}
