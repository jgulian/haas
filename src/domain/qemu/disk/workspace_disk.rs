//! Building the ext4 file system the guest mounts at /workspace from the workspace's archive.

use std::{fs, io, os::unix::ffi::OsStrExt, path::Path};

use tokio::process::Command;

use super::run;
use crate::domain::{Fault, GuestFault, HaasDomainFault};

/// The label the guest mounts the disk by.
const LABEL: &str = "workspace";

/// Builds a sparse ext4 disk of `size` bytes at `path`, holding the files of `archive`, a tar.gz,
/// all owned by `uid:gid`.
pub(super) async fn create(
    archive: Option<&Path>,
    path: &Path,
    size: u64,
    uid: u32,
    gid: u32,
) -> Result<(), Fault> {
    let parent = path.parent().expect("A disk is in its VM's directory");
    let staging = tempfile::Builder::new()
        .prefix(".workspace-")
        .tempdir_in(parent)
        .map_err(|error| files_failed(parent, error))?;
    let tree = staging.path().join("tree");
    fs::create_dir(&tree).map_err(|error| files_failed(&tree, error))?;
    if let Some(archive) = archive {
        let mut extract = Command::new("tar");
        extract.arg("-xpzf").arg(archive).arg("-C").arg(&tree);
        run(&mut extract).await.map_err(|fault| match fault {
            HaasDomainFault::Tool { stderr, .. } => {
                Fault::Guest(GuestFault(format!("Archive: {stderr}")))
            }
            fault => Fault::Haas(fault),
        })?;
    }

    let disk = fs::File::create(path).map_err(|error| files_failed(path, error))?;
    disk.set_len(size)
        .map_err(|error| files_failed(path, error))?;
    run(Command::new("mkfs.ext4")
        .args(["-F", "-q", "-L", LABEL, "-E"])
        .arg(format!("root_owner={uid}:{gid},lazy_journal_init=1"))
        .arg("-d")
        .arg(&tree)
        .arg(path))
    .await
    .map_err(Fault::Haas)?;

    // mkfs.ext4 copies the host's owners, so every file is given to the guest user.
    let mut script = Vec::new();
    owners(&tree, Path::new("/"), uid, gid, &mut script)?;
    if script.is_empty() {
        return Ok(());
    }
    let script_path = staging.path().join("owners");
    fs::write(&script_path, script).map_err(|error| files_failed(&script_path, error))?;
    let output = run(Command::new("debugfs")
        .arg("-w")
        .arg("-f")
        .arg(&script_path)
        .arg(path))
    .await
    .map_err(Fault::Haas)?;
    let errors = debugfs_errors(&output.stderr);
    if !errors.is_empty() {
        return Err(Fault::Haas(HaasDomainFault::Tool {
            command: "debugfs -w".into(),
            stderr: errors,
        }));
    }

    Ok(())
}

/// Adds to `script` the debugfs requests that give every file under `directory` to `uid:gid`.
/// `guest` is where `directory` is in the disk's file system.
fn owners(
    directory: &Path,
    guest: &Path,
    uid: u32,
    gid: u32,
    script: &mut Vec<u8>,
) -> Result<(), Fault> {
    let entries = fs::read_dir(directory).map_err(|error| files_failed(directory, error))?;
    for entry in entries {
        let entry = entry.map_err(|error| files_failed(directory, error))?;
        let path = guest.join(entry.file_name());
        let quoted = quote(&path)?;
        for field in [format!(" uid {uid}\n"), format!(" gid {gid}\n")] {
            script.extend_from_slice(b"sif ");
            script.extend_from_slice(&quoted);
            script.extend_from_slice(field.as_bytes());
        }

        let file_type = entry
            .file_type()
            .map_err(|error| files_failed(&entry.path(), error))?;
        if file_type.is_dir() {
            owners(&entry.path(), &path, uid, gid, script)?;
        }
    }

    Ok(())
}

/// `path` as one debugfs argument. debugfs splits requests on whitespace and lines, and inside
/// quotes `""` is a literal quote, so a name with a newline can't be addressed.
fn quote(path: &Path) -> Result<Vec<u8>, Fault> {
    let bytes = path.as_os_str().as_bytes();
    if bytes.contains(&b'\n') {
        return Err(Fault::Guest(GuestFault(format!(
            "Archive: A file name has a newline: {}",
            path.display()
        ))));
    }

    let mut quoted = vec![b'"'];
    for &byte in bytes {
        if byte == b'"' {
            quoted.push(b'"');
        }
        quoted.push(byte);
    }
    quoted.push(b'"');

    Ok(quoted)
}

/// debugfs reports failures on stderr with exit status 0, after its banner.
fn debugfs_errors(stderr: &[u8]) -> String {
    String::from_utf8_lossy(stderr)
        .lines()
        .filter(|line| !line.starts_with("debugfs ") && !line.contains("catastrophic mode"))
        .collect::<Vec<_>>()
        .join("\n")
}

fn files_failed(path: &Path, error: io::Error) -> Fault {
    Fault::Haas(HaasDomainFault::Files {
        path: path.into(),
        error,
    })
}
