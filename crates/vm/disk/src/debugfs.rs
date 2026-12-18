use std::io::Write;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::process::Command;

use domain::DriveError;

const MAX_LINE: usize = 8190;

pub(super) struct Debugfs {
    pub(super) disk_file: PathBuf,
}

pub(super) enum Request<'a> {
    List(&'a Path),
    Mkdir(&'a Path),
    Rmdir(&'a Path),
    Remove(&'a Path),
    Symlink {
        path: &'a Path,
        target: &'a Path,
    },
    Write {
        source: &'a Path,
        destination: &'a Path,
    },
    Dump {
        source: &'a Path,
        destination: &'a Path,
    },
    SetInodeField {
        path: &'a Path,
        field: InodeField,
        value: u32,
    },
}

pub(super) enum InodeField {
    Uid,
    Gid,
    Mode,
}

impl Debugfs {
    pub(super) fn directory(&self) -> &Path {
        self.disk_file
            .parent()
            .expect("A disk is in its VM's directory")
    }

    pub(super) fn run(&self, requests: &[Request<'_>]) -> Result<Vec<u8>, DriveError> {
        let mut script = Vec::new();
        for request in requests {
            let line = request.line();
            if line.len() > MAX_LINE || line.contains(&b'\n') || line.contains(&b'\r') {
                return Err(DriveError::InvalidPath);
            }
            script.extend(line);
            script.push(b'\n');
        }

        let mut script_file = tempfile::NamedTempFile::new_in(self.directory())
            .expect("A script can be made in the VM's directory");
        script_file
            .write_all(&script)
            .expect("A script in the VM's directory can be written");
        let output = Command::new("debugfs")
            .arg("-w")
            .arg("-f")
            .arg(script_file.path())
            .arg(&self.disk_file)
            .output()
            .expect("debugfs starts");
        assert!(
            output.status.success(),
            "debugfs exits cleanly: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let errors = debugfs_errors(&output.stderr);
        if errors.contains("File not found by ext2_lookup") {
            return Err(DriveError::NotFound);
        }
        if errors.contains("already exists") {
            return Err(DriveError::AlreadyExists);
        }
        if errors.contains("directory not empty") {
            return Err(DriveError::DirectoryNotEmpty);
        }
        if errors.contains("is not a directory") {
            return Err(DriveError::NotADirectory);
        }
        if errors.contains("file is a directory") {
            return Err(DriveError::IsADirectory);
        }
        if errors.contains("Could not allocate") {
            return Err(DriveError::NoSpace);
        }
        if !errors.is_empty() {
            return Err(DriveError::Corrupted);
        }

        Ok(output.stdout)
    }
}

impl Request<'_> {
    fn line(&self) -> Vec<u8> {
        match self {
            Request::List(path) => [b"ls -p ".as_slice(), &quote(path)].concat(),
            Request::Mkdir(path) => [b"mkdir ".as_slice(), &quote(path)].concat(),
            Request::Rmdir(path) => [b"rmdir ".as_slice(), &quote(path)].concat(),
            Request::Remove(path) => [b"rm ".as_slice(), &quote(path)].concat(),
            Request::Symlink { path, target } => {
                [b"symlink ".as_slice(), &quote(path), b" ", &quote(target)].concat()
            }
            Request::Write {
                source,
                destination,
            } => [
                b"write ".as_slice(),
                &quote(source),
                b" ",
                &quote(destination),
            ]
            .concat(),
            Request::Dump {
                source,
                destination,
            } => [
                b"dump ".as_slice(),
                &quote(source),
                b" ",
                &quote(destination),
            ]
            .concat(),
            Request::SetInodeField { path, field, value } => [
                b"set_inode_field ".as_slice(),
                &quote(path),
                format!(" {} {value}", field.name()).as_bytes(),
            ]
            .concat(),
        }
    }
}

impl InodeField {
    fn name(&self) -> &'static str {
        match self {
            InodeField::Uid => "uid",
            InodeField::Gid => "gid",
            InodeField::Mode => "mode",
        }
    }
}

/// `path` as one debugfs argument. debugfs splits requests on whitespace and
/// lines, and inside quotes `""` is a literal quote, so a name with a newline
/// can't be addressed.
fn quote(path: &Path) -> Vec<u8> {
    let mut quoted = vec![b'"'];
    for &byte in path.as_os_str().as_bytes() {
        if byte == b'"' {
            quoted.push(b'"');
        }
        quoted.push(byte);
    }
    quoted.push(b'"');

    quoted
}

/// debugfs reports failures on stderr with exit status 0, after its banner.
fn debugfs_errors(stderr: &[u8]) -> String {
    String::from_utf8_lossy(stderr)
        .lines()
        .filter(|line| !line.starts_with("debugfs ") && !line.contains("catastrophic mode"))
        .collect::<Vec<_>>()
        .join("\n")
}
