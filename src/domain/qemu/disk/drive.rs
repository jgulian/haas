use std::{
    fs,
    io::Write,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    process::Command,
};

use super::{
    debugfs::{Debugfs, InodeField, Request},
    run,
};
use crate::domain::{DomainFault, Fault, GuestFault};

const WORKSPACE: &str = "/workspace";

pub(super) struct Drive {
    debugfs: Debugfs,
}

impl Drive {
    pub(super) fn new(disk_file: PathBuf) -> Drive {
        Drive {
            debugfs: Debugfs { disk_file },
        }
    }

    pub(super) fn grow(&self, extra_bytes: u64) -> Result<(), DomainFault> {
        let disk_file = &self.debugfs.disk_file;
        let opened = fs::OpenOptions::new().write(true).open(disk_file);
        let grown = opened.and_then(|disk| disk.set_len(disk.metadata()?.len() + extra_bytes));
        grown.map_err(|error| DomainFault(format!("{}: {error}", disk_file.display())))?;
        run(Command::new("resize2fs").arg(disk_file))?;

        Ok(())
    }

    pub(super) fn read(&self, path: &Path) -> Result<Vec<u8>, DomainFault> {
        let copy = tempfile::NamedTempFile::new_in(self.debugfs.directory()).map_err(|error| {
            DomainFault(format!("{}: {error}", self.debugfs.directory().display()))
        })?;
        self.debugfs.run(&[Request::Dump {
            source: path.into(),
            destination: copy.path().into(),
        }])?;

        fs::read(copy.path())
            .map_err(|error| DomainFault(format!("{}: {error}", copy.path().display())))
    }

    pub(super) fn write(&self, path: &Path, contents: &[u8]) -> Result<(), DomainFault> {
        let mut source =
            tempfile::NamedTempFile::new_in(self.debugfs.directory()).map_err(|error| {
                DomainFault(format!("{}: {error}", self.debugfs.directory().display()))
            })?;
        source
            .write_all(contents)
            .map_err(|error| DomainFault(format!("{}: {error}", source.path().display())))?;

        self.debugfs.run(&[Request::Write {
            source: source.path().into(),
            destination: path.into(),
        }])
    }

    pub(super) fn mkdir(&self, path: &Path) -> Result<(), DomainFault> {
        self.debugfs.run(&[Request::Mkdir(path.into())])
    }

    pub(super) fn rmdir(&self, path: &Path) -> Result<(), DomainFault> {
        self.debugfs.run(&[Request::Rmdir(path.into())])
    }

    pub(super) fn remove(&self, path: &Path) -> Result<(), DomainFault> {
        self.debugfs.run(&[Request::Remove(path.into())])
    }

    pub(super) fn set_owner(&self, path: &Path, uid: u32, gid: u32) -> Result<(), DomainFault> {
        self.debugfs.run(&[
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
    }

    pub(super) fn set_mode(&self, path: &Path, mode: u32) -> Result<(), DomainFault> {
        self.debugfs.run(&[Request::SetInodeField {
            path: path.into(),
            field: InodeField::Mode,
            value: mode,
        }])
    }

    pub(super) fn add_workspace(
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

        self.debugfs.run(&requests).map_err(Fault::Haas)
    }
}
