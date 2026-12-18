use std::collections::BTreeMap;
use std::ffi::{OsStr, OsString};
use std::fs::File;
use std::io::{self, BufReader, Write};
use std::num::NonZeroU32;
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Mutex;
use std::{fs, str};

use flate2::bufread::MultiGzDecoder;
use tar::{Archive, Header};

use super::debugfs::{Debugfs, InodeField, Request};
use super::{inside_root, room, unpacked_with};
use domain::{DomainDrive, DriveEntry, DriveEntryKind, DriveError, DriveMetadata, Fault};

const FILE_TYPE: u32 = 0o170000;

const PERMISSIONS: u32 = 0o7777;

const NOT_AN_ARCHIVE: Fault = Fault::Guest("Archive: It isn't a tar.gz");

pub struct Drive {
    debugfs: Debugfs,
    online: Mutex<bool>,
}

/// What an entry of a workspace archive is on the drive.
enum Unpacked {
    Directory,
    /// A file with the contents of the host file given.
    File(PathBuf),
    /// A symlink to the target given.
    Symlink(PathBuf),
}

/// An archive entry's owner and permissions.
struct Owner {
    uid: u32,
    gid: u32,
    mode: u32,
}

/// A workspace archive's entries by their paths in the workspace.
type ArchiveEntries = BTreeMap<PathBuf, (Unpacked, Owner)>;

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

    /// Unpacks the tar.gz `archive` into `directory`, which it makes, growing
    /// the disk by the room its files take ([`room`]) first. Each entry keeps
    /// its owner and permissions, and the directories its entries are in that
    /// it doesn't name are root's. A hard link becomes a copy of its target,
    /// and symlinks are made last, so nothing is written through one.
    ///
    /// The archive is untrusted, so what's wrong with it is the guest's fault:
    /// an entry that leaves `directory`, is under an entry that isn't a
    /// directory, isn't a file, directory or link, or is a hard link whose
    /// target isn't a file before it, a name debugfs can't take, or files
    /// past [`super::UNPACKED_LIMIT`].
    pub fn unpack_archive(&self, archive: &Path, directory: &Path) -> Result<(), Fault> {
        let scratch = tempfile::tempdir_in(self.debugfs.directory())
            .expect("A scratch directory can be made beside the disk");
        let (mut entries, bytes) = read_archive(archive, scratch.path())?;

        let mut parents = Vec::new();
        for path in entries.keys() {
            for parent in path.ancestors().skip(1) {
                match entries.get(parent) {
                    Some((Unpacked::Directory, _)) => {}
                    Some(_) => {
                        return Err(Fault::Guest(
                            "Archive: An entry is under one that isn't a directory",
                        ));
                    }
                    None if parent.as_os_str().is_empty() => {}
                    None => parents.push(parent.to_path_buf()),
                }
            }
        }
        for parent in parents {
            entries.insert(parent, (Unpacked::Directory, Owner::ROOT));
        }
        self.grow(room(bytes, entries.len() as u64))?;

        let paths: Vec<PathBuf> = entries.keys().map(|path| directory.join(path)).collect();
        let mut requests = vec![Request::Mkdir(directory)];
        let mut symlinks = Vec::new();
        for (path, (unpacked, owner)) in paths.iter().zip(entries.values()) {
            let (made, file_type, made_in) = match unpacked {
                Unpacked::Directory => (Request::Mkdir(path), 0o040000, &mut requests),
                Unpacked::File(source) => (
                    Request::Write {
                        source,
                        destination: path,
                    },
                    0o100000,
                    &mut requests,
                ),
                Unpacked::Symlink(target) => {
                    (Request::Symlink { path, target }, 0o120000, &mut symlinks)
                }
            };
            made_in.push(made);
            made_in.extend(owner.requests(path, file_type));
        }
        requests.extend(symlinks);

        self.run(&requests).map(drop).map_err(|error| match error {
            DriveError::NoSpace => Fault::Guest("Archive: It doesn't fit on the drive"),
            DriveError::InvalidPath => {
                Fault::Guest("Archive: A name is too long for debugfs or has a newline")
            }
            _ => Fault::Guest("Archive: debugfs can't unpack an entry"),
        })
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

/// The entries of the tar.gz `archive` by path, the files' contents copied
/// into `scratch`, and the bytes of the files, failing as
/// [`Drive::unpack_archive`] says.
fn read_archive(archive: &Path, scratch: &Path) -> Result<(ArchiveEntries, u64), Fault> {
    let archive = File::open(archive).expect("The archive can be opened");
    let mut archive = Archive::new(MultiGzDecoder::new(BufReader::new(archive)));
    let mut entries = BTreeMap::new();
    let mut unpacked = 0;
    let mut bytes = 0;
    for (number, entry) in archive.entries().map_err(|_| NOT_AN_ARCHIVE)?.enumerate() {
        let mut entry = entry.map_err(|_| NOT_AN_ARCHIVE)?;
        if entry.header().entry_type().is_pax_global_extensions() {
            continue;
        }
        let path = inside_root(&entry.path_bytes()).ok_or(Fault::Guest(
            "Archive: An entry's name leaves the workspace",
        ))?;
        let owner = Owner::of(entry.header()).ok_or(NOT_AN_ARCHIVE)?;
        let entry_type = entry.header().entry_type();
        let (unpacked_entry, size) = if entry_type.is_dir() {
            (Unpacked::Directory, 0)
        } else if entry_type.is_file() {
            let copy = scratch.join(number.to_string());
            (Unpacked::File(copy), entry.size())
        } else if entry_type.is_hard_link() {
            let target = entry
                .link_name_bytes()
                .and_then(|target| inside_root(&target));
            let Some((Unpacked::File(copy), _)) = target.and_then(|target| entries.get(&target))
            else {
                return Err(Fault::Guest(
                    "Archive: A hard link's target isn't a file before it",
                ));
            };
            let size = fs::metadata(copy).expect("A copy can be read").len();
            (Unpacked::File(copy.clone()), size)
        } else if entry_type.is_symlink() {
            let target = entry.link_name_bytes().unwrap_or_default();
            let target = PathBuf::from(OsStr::from_bytes(&target));
            (Unpacked::Symlink(target), 0)
        } else {
            return Err(Fault::Guest(
                "Archive: An entry isn't a file, directory or link",
            ));
        };
        unpacked = unpacked_with(unpacked, size)
            .ok_or(Fault::Guest("Archive: It unpacks to more than 8 GiB"))?;
        bytes += size;
        if let Unpacked::File(copy) = &unpacked_entry
            && entry_type.is_file()
        {
            let mut copy =
                File::create_new(copy).expect("A copy can be made in the scratch directory");
            io::copy(&mut entry, &mut copy).map_err(|_| NOT_AN_ARCHIVE)?;
        }
        if !path.as_os_str().is_empty() {
            entries.insert(path, (unpacked_entry, owner));
        }
    }

    Ok((entries, bytes))
}

impl Owner {
    /// Root's, with the permissions a directory gets by default.
    const ROOT: Owner = Owner {
        uid: 0,
        gid: 0,
        mode: 0o755,
    };

    /// The owner and permissions `header` gives, or `None` when they aren't
    /// numbers or the owner's IDs are past 32 bits.
    fn of(header: &Header) -> Option<Owner> {
        Some(Owner {
            uid: header.uid().ok()?.try_into().ok()?,
            gid: header.gid().ok()?.try_into().ok()?,
            mode: header.mode().ok()? & PERMISSIONS,
        })
    }

    /// The requests that give `path`, whose file type is `file_type`, this
    /// owner and these permissions.
    fn requests<'a>(&self, path: &'a Path, file_type: u32) -> [Request<'a>; 3] {
        [
            Request::SetInodeField {
                path,
                field: InodeField::Uid,
                value: self.uid,
            },
            Request::SetInodeField {
                path,
                field: InodeField::Gid,
                value: self.gid,
            },
            Request::SetInodeField {
                path,
                field: InodeField::Mode,
                value: file_type | self.mode,
            },
        ]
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
