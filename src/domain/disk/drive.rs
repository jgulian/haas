use std::{
    ffi::OsString,
    fs,
    io::Write,
    os::unix::{ffi::OsStringExt, fs::MetadataExt},
    path::{Path, PathBuf},
    process::Command,
    str,
    sync::{Arc, Mutex},
};

use super::debugfs::{Debugfs, InodeField, Request};
use crate::domain::{
    DomainDrive, DomainFault, DriveEntry, DriveEntryKind, DriveError, DriveMetadata, Fault,
    GuestFault,
};

const WORKSPACE: &str = "/workspace";

const FILE_TYPE: u32 = 0o170000;

const PERMISSIONS: u32 = 0o7777;

#[derive(Clone)]
pub(crate) struct Drive {
    debugfs: Debugfs,
    online: Arc<Mutex<bool>>,
}

struct Listed {
    name: OsString,
    mode: u32,
    uid: u32,
    gid: u32,
    size: u64,
}

impl Drive {
    pub(crate) fn new(disk_file: PathBuf) -> Drive {
        Drive {
            debugfs: Debugfs { disk_file },
            online: Arc::new(Mutex::new(false)),
        }
    }

    pub(crate) fn set_online(&self, online: bool) {
        *self.online.lock().unwrap() = online;
    }

    pub(crate) fn is_online(&self) -> bool {
        *self.online.lock().unwrap()
    }

    pub(crate) fn grow(&self, extra_bytes: u64) -> Result<(), DomainFault> {
        let disk_file = &self.debugfs.disk_file;
        let opened = fs::OpenOptions::new().write(true).open(disk_file);
        let grown = opened.and_then(|disk| disk.set_len(disk.metadata()?.len() + extra_bytes));
        grown.map_err(|error| DomainFault(format!("{}: {error}", disk_file.display())))?;
        let mut resize = Command::new("resize2fs");
        resize.arg(disk_file);
        let output = resize
            .output()
            .map_err(|error| DomainFault(format!("{resize:?}: Spawning failed: {error}")))?;
        if !output.status.success() {
            return Err(DomainFault(format!(
                "{resize:?}: The command failed: {}",
                String::from_utf8_lossy(&output.stderr)
            )));
        }

        Ok(())
    }

    pub(crate) fn add_workspace(
        &self,
        archive: Option<&Path>,
        uid: u32,
        gid: u32,
    ) -> Result<(), Fault> {
        let directory = self.debugfs.directory();
        let staging = tempfile::Builder::new()
            .prefix(".workspace-")
            .tempdir_in(directory)
            .map_err(|error| {
                Fault::Haas(DomainFault(format!("{}: {error}", directory.display())))
            })?;
        if let Some(archive) = archive {
            let mut extract = Command::new("tar");
            extract
                .arg("-xpzf")
                .arg(archive)
                .arg("-C")
                .arg(staging.path());
            let output = extract.output().map_err(|error| {
                Fault::Haas(DomainFault(format!(
                    "{extract:?}: Spawning failed: {error}"
                )))
            })?;
            if !output.status.success() {
                return Err(Fault::Guest(GuestFault(format!(
                    "Archive: {}",
                    String::from_utf8_lossy(&output.stderr)
                ))));
            }
        }

        let workspace = PathBuf::from(WORKSPACE);
        let mut requests = vec![
            Request::Mkdir(workspace.clone()),
            Request::SetInodeField {
                path: workspace.clone(),
                field: InodeField::Uid,
                value: uid,
            },
            Request::SetInodeField {
                path: workspace.clone(),
                field: InodeField::Gid,
                value: gid,
            },
        ];
        let mut directories = vec![(staging.path().to_path_buf(), workspace)];
        while let Some((source_directory, destination_directory)) = directories.pop() {
            let entries = fs::read_dir(&source_directory).map_err(|error| {
                Fault::Haas(DomainFault(format!(
                    "{}: {error}",
                    source_directory.display()
                )))
            })?;
            for entry in entries {
                let entry = entry.map_err(|error| {
                    Fault::Haas(DomainFault(format!(
                        "{}: {error}",
                        source_directory.display()
                    )))
                })?;
                let source = entry.path();
                let metadata = entry.metadata().map_err(|error| {
                    Fault::Haas(DomainFault(format!("{}: {error}", source.display())))
                })?;
                let destination = destination_directory.join(entry.file_name());
                if metadata.is_dir() {
                    requests.push(Request::Mkdir(destination.clone()));
                    directories.push((source, destination.clone()));
                } else if metadata.is_file() {
                    requests.push(Request::Write {
                        source,
                        destination: destination.clone(),
                    });
                } else {
                    return Err(Fault::Guest(GuestFault(format!(
                        "Archive: {} is neither a file nor a directory",
                        destination.display()
                    ))));
                }

                requests.extend([
                    Request::SetInodeField {
                        path: destination.clone(),
                        field: InodeField::Uid,
                        value: uid,
                    },
                    Request::SetInodeField {
                        path: destination.clone(),
                        field: InodeField::Gid,
                        value: gid,
                    },
                    Request::SetInodeField {
                        path: destination,
                        field: InodeField::Mode,
                        value: metadata.mode(),
                    },
                ]);
            }
        }

        self.run(&requests).map(drop).map_err(|error| match error {
            DriveError::NoSpace => {
                Fault::Guest(GuestFault("Archive: It doesn't fit on the disk".into()))
            }
            DriveError::InvalidPath => {
                Fault::Guest(GuestFault("Archive: A path debugfs can't take".into()))
            }
            error => panic!("Writing a new workspace only fails on a fault: {error:?}"),
        })
    }

    fn run(&self, requests: &[Request]) -> Result<Vec<u8>, DriveError> {
        let online = self.online.lock().unwrap();
        assert!(!*online, "Nothing edits a VM's disk while it runs");

        self.debugfs.run(requests)
    }

    fn list(&self, directory: &Path) -> Result<Vec<Listed>, DriveError> {
        let output = self.run(&[Request::List(directory.into())])?;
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
            (Some(directory), Some(name)) => (directory, name.to_owned()),
            _ => (path, OsString::from(".")),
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
            source: path.into(),
            destination: copy.path().into(),
        }])?;

        Ok(fs::read(copy.path()).expect("A copy in the VM's directory can be read"))
    }

    fn write(&mut self, path: &Path, contents: &[u8]) -> Result<(), DriveError> {
        let earlier = match self.listed(path) {
            Ok(listed) if listed.kind() == DriveEntryKind::Directory => {
                return Err(DriveError::IsADirectory);
            }
            Ok(listed) => Some(listed),
            Err(DriveError::NotFound) => None,
            Err(error) => return Err(error),
        };
        let mut source = tempfile::NamedTempFile::new_in(self.debugfs.directory())
            .expect("A source can be made in the VM's directory");
        source
            .write_all(contents)
            .expect("A source in the VM's directory can be written");

        let mut requests = Vec::new();
        if earlier.is_some() {
            requests.push(Request::Remove(path.into()));
        }
        requests.push(Request::Write {
            source: source.path().into(),
            destination: path.into(),
        });
        if let Some(earlier) = earlier {
            requests.extend([
                Request::SetInodeField {
                    path: path.into(),
                    field: InodeField::Uid,
                    value: earlier.uid,
                },
                Request::SetInodeField {
                    path: path.into(),
                    field: InodeField::Gid,
                    value: earlier.gid,
                },
                Request::SetInodeField {
                    path: path.into(),
                    field: InodeField::Mode,
                    value: 0o100000 | (earlier.mode & PERMISSIONS),
                },
            ]);
        }

        self.run(&requests).map(drop)
    }

    fn create_directory(&mut self, path: &Path) -> Result<(), DriveError> {
        self.run(&[Request::Mkdir(path.into())]).map(drop)
    }

    fn remove_directory(&mut self, path: &Path) -> Result<(), DriveError> {
        self.run(&[Request::Rmdir(path.into())]).map(drop)
    }

    fn remove_file(&mut self, path: &Path) -> Result<(), DriveError> {
        self.run(&[Request::Remove(path.into())]).map(drop)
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
                path: path.into(),
                field: InodeField::Uid,
                value: uid,
            },
            Request::SetInodeField {
                path: path.into(),
                field: InodeField::Gid,
                value: gid,
            },
        ])
        .map(drop)
    }

    fn set_mode(&mut self, path: &Path, mode: u32) -> Result<(), DriveError> {
        let listed = self.listed(path)?;

        self.run(&[Request::SetInodeField {
            path: path.into(),
            field: InodeField::Mode,
            value: (listed.mode & FILE_TYPE) | (mode & PERMISSIONS),
        }])
        .map(drop)
    }
}
