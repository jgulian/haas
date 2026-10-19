//! The host-built ext4 filesystem that the guest image mounts at /workspace.
use anyhow::{Context, Result, ensure};
use std::{
    ffi::OsString,
    os::unix::ffi::{OsStrExt, OsStringExt},
    path::Path,
};
use tokio::process::Command;

use super::super::{
    config::{GUEST_GID, GUEST_UID},
    host::checked,
    layout::WORKSPACE_LABEL,
};

/// Logical size of each sparse workspace disk.
const SIZE_BYTES: u64 = 16 << 30;

/// Extracts a tar.gz archive, or nothing without one, into a new sparse raw ext4 image whose
/// files belong to the guest user.
///
/// # Assumptions
/// - `image` does not exist and its parent directory does.
///
/// # Errors
/// - `archive` cannot be extracted, or `tar`, `mkfs.ext4` or `debugfs` are missing or fail.
///
/// # Steps
/// 1. Extract the archive into a staging directory beside `image`.
/// 2. Create a sparse file and build the ext4 filesystem from the staged tree.
/// 3. Reassign every inode to the guest user with a `debugfs` script.
pub(crate) async fn create(archive: Option<&Path>, image: &Path) -> Result<()> {
    let staging = tempfile::Builder::new()
        .prefix(".workspace-")
        .tempdir_in(image.parent().context("Workspace disk needs a parent")?)?;
    let tree = staging.path().join("tree");
    tokio::fs::create_dir(&tree).await?;
    if let Some(archive) = archive {
        checked(
            Command::new("tar")
                .arg("-xpzf")
                .arg(archive)
                .arg("-C")
                .arg(&tree),
        )
        .await
        .context("Extract workspace archive")?;
    }

    tokio::fs::File::create(image)
        .await?
        .set_len(SIZE_BYTES)
        .await?;
    // The image is freshly sparse, so its unwritten journal already reads as zeros.
    checked(
        Command::new("mkfs.ext4")
            .args(["-F", "-q", "-L", WORKSPACE_LABEL, "-E"])
            .arg(format!(
                "root_owner={GUEST_UID}:{GUEST_GID},lazy_journal_init=1"
            ))
            .arg("-d")
            .arg(&tree)
            .arg(image),
    )
    .await
    .context("Create workspace filesystem; requires mkfs.ext4 (e2fsprogs)")?;

    // mkfs.ext4 copies the host owners, so every copied inode is reassigned.
    let mut script = Vec::new();
    owners(&tree, Path::new("/"), &mut script)?;
    let script_path = staging.path().join("owners");
    tokio::fs::write(&script_path, script).await?;
    let output = Command::new("debugfs")
        .arg("-w")
        .arg("-f")
        .arg(&script_path)
        .arg(image)
        .kill_on_drop(true)
        .output()
        .await
        .context("Run debugfs; workspace disks require debugfs (e2fsprogs)")?;
    let errors = debugfs_errors(&output.stderr);
    ensure!(
        output.status.success() && errors.is_empty(),
        "Set workspace file owners: {errors}"
    );

    Ok(())
}

fn owners(directory: &Path, guest: &Path, script: &mut Vec<u8>) -> Result<()> {
    for entry in std::fs::read_dir(directory)? {
        let entry = entry?;
        let path = guest.join(entry.file_name());
        let quoted = debugfs_quote_path(&path)?;
        for field in [format!(" uid {GUEST_UID}\n"), format!(" gid {GUEST_GID}\n")] {
            script.extend_from_slice(b"sif ");
            script.extend_from_slice(quoted.as_bytes());
            script.extend_from_slice(field.as_bytes());
        }

        if entry.file_type()?.is_dir() {
            owners(&entry.path(), &path, script)?;
        }
    }

    Ok(())
}

/// debugfs splits requests on whitespace and lines; inside quotes, "" is a literal quote.
fn debugfs_quote_path(path: &Path) -> Result<OsString> {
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
fn debugfs_errors(stderr: &[u8]) -> String {
    String::from_utf8_lossy(stderr)
        .lines()
        .filter(|line| !line.starts_with("debugfs ") && !line.contains("catastrophic mode"))
        .collect::<Vec<_>>()
        .join("\n")
}
