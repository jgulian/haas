use std::ffi::{OsStr, OsString};
use std::io::Write;
use std::num::NonZeroU32;
use std::os::unix::ffi::OsStringExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Mutex;
use std::{fs, str};

use super::debugfs::{Debugfs, InodeField, Request};
use domain::{DomainDrive, DriveEntry, DriveEntryKind, DriveError, DriveMetadata, Fault};

const FILE_TYPE: u32 = 0o170000;

const PERMISSIONS: u32 = 0o7777;

pub struct Drive {
    debugfs: Debugfs,
    online: Mutex<bool>,
}

struct Listed {
    name: OsString,
    mode: u32,
    uid: u32,
    gid: u32,
    size: u64,
}

impl Drive {
    /// Copies the base image and grows the new disk and filesystem by
    /// `extra_gib` GiB before first boot.
    pub async fn from_image(
        source: PathBuf,
        target: PathBuf,
        extra_gib: NonZeroU32,
    ) -> Result<Drive, Fault> {
        tokio::task::spawn_blocking(move || {
            super::copy_file(&source, &target)?;
            let drive = Drive::new(target);
            drive.grow(u64::from(extra_gib.get()) << 30)?;

            Ok(drive)
        })
        .await
        .expect("Filling a disk doesn't panic")
    }

    pub fn new(disk_file: PathBuf) -> Drive {
        Drive {
            debugfs: Debugfs { disk_file },
            online: Mutex::new(false),
        }
    }

    pub fn set_online(&self, online: bool) {
        *self.online.lock().unwrap() = online;
    }

    pub fn is_online(&self) -> bool {
        *self.online.lock().unwrap()
    }

    /// Extends the disk file and its ext4 filesystem together.
    fn grow(&self, extra_bytes: u64) -> Result<(), Fault> {
        let disk_file = &self.debugfs.disk_file;
        let opened = fs::OpenOptions::new().write(true).open(disk_file);
        let grown = opened.and_then(|disk| disk.set_len(disk.metadata()?.len() + extra_bytes));
        grown.map_err(|_| Fault::Domain("disk: Growing the file failed"))?;
        let mut resize = Command::new("resize2fs");
        resize.arg(disk_file);
        let output = resize
            .output()
            .map_err(|_| Fault::Domain("resize2fs: Spawning failed"))?;
        if !output.status.success() {
            return Err(Fault::Domain("resize2fs: The command failed"));
        }

        Ok(())
    }

    fn run(&self, requests: &[Request<'_>]) -> Result<Vec<u8>, DriveError> {
        let online = self.online.lock().unwrap();
        assert!(!*online, "Nothing edits a VM's disk while it runs");

        self.debugfs.run(requests)
    }

    fn list(&self, directory: &Path) -> Result<Vec<Listed>, DriveError> {
        let output = self.run(&[Request::List(directory)])?;
        let echoed = output
            .iter()
            .position(|&byte| byte == b'\n')
            .map_or(output.len(), |end| end + 1);
        let fields: Vec<&[u8]> = output[echoed..].split(|&byte| byte == b'/').collect();
        let listed = match fields.split_first() {
            Some((first, entries)) if first.is_empty() && entries.len() % 7 == 0 => {
                entries.chunks(7).map(Listed::parse).collect()
            }
            _ => None,
        };

        Ok(listed.unwrap_or_else(|| {
            panic!(
                "debugfs ls -p {}: A listing we can't read: {}",
                directory.display(),
                String::from_utf8_lossy(&output)
            )
        }))
    }

    fn listed(&self, path: &Path) -> Result<Listed, DriveError> {
        let (directory, name) = match (path.parent(), path.file_name()) {
            (Some(directory), Some(name)) => (directory, name),
            _ => (path, OsStr::new(".")),
        };

        self.list(directory)?
            .into_iter()
            .find(|listed| listed.name == name)
            .ok_or(DriveError::NotFound)
    }
}

impl Listed {
    fn parse(fields: &[&[u8]]) -> Option<Listed> {
        Some(Listed {
            name: OsString::from_vec(fields[4].to_vec()),
            mode: u32::from_str_radix(str::from_utf8(fields[1]).ok()?, 8).ok()?,
            uid: str::from_utf8(fields[2]).ok()?.parse().ok()?,
            gid: str::from_utf8(fields[3]).ok()?.parse().ok()?,
            size: match fields[5] {
                b"" => 0,
                size => str::from_utf8(size).ok()?.parse().ok()?,
            },
        })
    }

    fn kind(&self) -> DriveEntryKind {
        match self.mode & FILE_TYPE {
            0o040000 => DriveEntryKind::Directory,
            0o100000 => DriveEntryKind::File,
            0o120000 => DriveEntryKind::Symlink,
            _ => DriveEntryKind::Other,
        }
    }
}

impl DomainDrive for Drive {
    fn read(&self, path: &Path) -> Result<Vec<u8>, DriveError> {
        if self.listed(path)?.kind() == DriveEntryKind::Directory {
            return Err(DriveError::IsADirectory);
        }
        let copy = tempfile::NamedTempFile::new_in(self.debugfs.directory())
            .expect("A copy can be made in the VM's directory");
        self.run(&[Request::Dump {
            source: path,
            destination: copy.path(),
        }])?;

        Ok(fs::read(copy.path()).expect("A copy in the VM's directory can be read"))
    }

    fn write(&mut self, path: &Path, contents: &[u8]) -> Result<(), DriveError> {
        let mut source = tempfile::NamedTempFile::new_in(self.debugfs.directory())
            .expect("A source can be made in the VM's directory");
        source
            .write_all(contents)
            .expect("A source in the VM's directory can be written");

        self.write_file(path, source.path())
    }

    fn write_file(&mut self, path: &Path, source: &Path) -> Result<(), DriveError> {
        let earlier = match self.listed(path) {
            Ok(listed) if listed.kind() == DriveEntryKind::Directory => {
                return Err(DriveError::IsADirectory);
            }
            Ok(listed) => Some(listed),
            Err(DriveError::NotFound) => None,
            Err(error) => return Err(error),
        };
        let mut requests = Vec::new();
        if earlier.is_some() {
            requests.push(Request::Remove(path));
        }
        requests.push(Request::Write {
            source,
            destination: path,
        });
        if let Some(earlier) = earlier {
            requests.extend([
                Request::SetInodeField {
                    path,
                    field: InodeField::Uid,
                    value: earlier.uid,
                },
                Request::SetInodeField {
                    path,
                    field: InodeField::Gid,
                    value: earlier.gid,
                },
                Request::SetInodeField {
                    path,
                    field: InodeField::Mode,
                    value: 0o100000 | (earlier.mode & PERMISSIONS),
                },
            ]);
        }

        self.run(&requests).map(drop)
    }

    fn create_directory(&mut self, path: &Path) -> Result<(), DriveError> {
        self.run(&[Request::Mkdir(path)]).map(drop)
    }

    fn remove_directory(&mut self, path: &Path) -> Result<(), DriveError> {
        self.run(&[Request::Rmdir(path)]).map(drop)
    }

    fn remove_file(&mut self, path: &Path) -> Result<(), DriveError> {
        self.run(&[Request::Remove(path)]).map(drop)
    }

    fn metadata(&self, path: &Path) -> Result<DriveMetadata, DriveError> {
        let listed = self.listed(path)?;

        Ok(DriveMetadata {
            kind: listed.kind(),
            size: listed.size,
            uid: listed.uid,
            gid: listed.gid,
            mode: listed.mode & PERMISSIONS,
        })
    }

    fn read_directory(&self, path: &Path) -> Result<Vec<DriveEntry>, DriveError> {
        Ok(self
            .list(path)?
            .into_iter()
            .filter(|listed| listed.name != "." && listed.name != "..")
            .map(|listed| DriveEntry {
                kind: listed.kind(),
                name: listed.name,
            })
            .collect())
    }

    fn set_owner(&mut self, path: &Path, uid: u32, gid: u32) -> Result<(), DriveError> {
        self.run(&[
            Request::SetInodeField {
                path,
                field: InodeField::Uid,
                value: uid,
            },
            Request::SetInodeField {
                path,
                field: InodeField::Gid,
                value: gid,
            },
        ])
        .map(drop)
    }

    fn set_mode(&mut self, path: &Path, mode: u32) -> Result<(), DriveError> {
        let listed = self.listed(path)?;

        self.run(&[Request::SetInodeField {
            path,
            field: InodeField::Mode,
            value: (listed.mode & FILE_TYPE) | (mode & PERMISSIONS),
        }])
        .map(drop)
    }
}
