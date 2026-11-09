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
use crate::domain::{Fault, GuestFault, HaasDomainFault};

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

    pub(super) fn grow(&self, extra_bytes: u64) -> Result<(), HaasDomainFault> {
        let disk_file = &self.debugfs.disk_file;
        let opened = fs::OpenOptions::new().write(true).open(disk_file);
        let grown = opened.and_then(|disk| disk.set_len(disk.metadata()?.len() + extra_bytes));
        grown.map_err(|error| HaasDomainFault::Files {
            path: disk_file.clone(),
            error,
        })?;
        run(Command::new("resize2fs").arg(disk_file))?;

        Ok(())
    }

    pub(super) fn read(&self, path: &Path) -> Result<Vec<u8>, HaasDomainFault> {
        let copy = tempfile::NamedTempFile::new_in(self.debugfs.directory()).map_err(|error| {
            HaasDomainFault::Files {
                path: self.debugfs.directory().into(),
                error,
            }
        })?;
        self.debugfs.run(&[Request::Dump {
            source: path.into(),
            destination: copy.path().into(),
        }])?;

        fs::read(copy.path()).map_err(|error| HaasDomainFault::Files {
            path: copy.path().into(),
            error,
        })
    }

    pub(super) fn write(&self, path: &Path, contents: &[u8]) -> Result<(), HaasDomainFault> {
        let mut source =
            tempfile::NamedTempFile::new_in(self.debugfs.directory()).map_err(|error| {
                HaasDomainFault::Files {
                    path: self.debugfs.directory().into(),
                    error,
                }
            })?;
        source
            .write_all(contents)
            .map_err(|error| HaasDomainFault::Files {
                path: source.path().into(),
                error,
            })?;

        self.debugfs.run(&[Request::Write {
            source: source.path().into(),
            destination: path.into(),
        }])
    }

    pub(super) fn mkdir(&self, path: &Path) -> Result<(), HaasDomainFault> {
        self.debugfs.run(&[Request::Mkdir(path.into())])
    }

    pub(super) fn rmdir(&self, path: &Path) -> Result<(), HaasDomainFault> {
        self.debugfs.run(&[Request::Rmdir(path.into())])
    }

    pub(super) fn remove(&self, path: &Path) -> Result<(), HaasDomainFault> {
        self.debugfs.run(&[Request::Remove(path.into())])
    }

    pub(super) fn set_owner(&self, path: &Path, uid: u32, gid: u32) -> Result<(), HaasDomainFault> {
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

    pub(super) fn set_mode(&self, path: &Path, mode: u32) -> Result<(), HaasDomainFault> {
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
                Fault::Haas(HaasDomainFault::Files {
                    path: directory.into(),
                    error,
                })
            })?;
        if let Some(archive) = archive {
            let mut extract = Command::new("tar");
            extract
                .arg("-xpzf")
                .arg(archive)
                .arg("-C")
                .arg(staging.path());
            run(&mut extract).map_err(|fault| match fault {
                HaasDomainFault::Tool { stderr, .. } => {
                    Fault::Guest(GuestFault(format!("Archive: {stderr}")))
                }
                fault => Fault::Haas(fault),
            })?;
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
                Fault::Haas(HaasDomainFault::Files {
                    path: source_directory.clone(),
                    error,
                })
            })?;
            for entry in entries {
                let entry = entry.map_err(|error| {
                    Fault::Haas(HaasDomainFault::Files {
                        path: source_directory.clone(),
                        error,
                    })
                })?;
                let source = entry.path();
                let metadata = entry.metadata().map_err(|error| {
                    Fault::Haas(HaasDomainFault::Files {
                        path: source.clone(),
                        error,
                    })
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
