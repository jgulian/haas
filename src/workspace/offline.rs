//! Answers `read_file` and `write_file` for a hibernated workspace from its saved disk, without
//! restoring its VM, or says the request needs the VM. A write answered here leaves the disk
//! alone: it is pending until a restore replays it through the guest, and reads find it first.
//! An answer is given only when the guest is certain to give the same one; anything else waits
//! for the VM. The decisions are pure functions over what the disk holds; [`answer`] does the
//! I/O. Start at [`answer`].

#[cfg(test)]
mod tests;

use std::collections::BTreeMap;

use anyhow::Result;
use tempfile::NamedTempFile;

use super::{
    files::stored,
    vm::{
        GUEST_WORKSPACE,
        qemu::{Access, FreeSpace, Inode, InodeKind, OfflineDisk},
    },
};
use crate::{
    file_store::{FileStore, ObjectKey},
    tools::{FileError, WorkspaceResult, WorkspaceTool},
};

/// The longest name answered offline. The guest's `write_file` stages a file named
/// `.<name>.XXXXXXXX` beside its target, which must fit in ext4's 255 bytes.
const LONGEST_NAME: usize = 200;

/// Space a write leaves free for the file system's own blocks and for what the guest's other
/// writers might have reserved, in bytes.
const SPACE_MARGIN: u64 = 64 << 20;

/// Free inodes a write leaves.
const INODE_MARGIN: u64 = 1024;

/// A path below the workspace directory, as its names.
type Names = Vec<String>;

/// The writes answered offline that the saved disk doesn't hold yet, by path. A pending file is
/// the guest user's, readable by it; the directories its write creates are the guest user's
/// and open to it.
///
/// # Assumptions
/// - The file store never deletes a written object, so a restore can replay its write.
#[derive(Default)]
pub(super) struct PendingWrites {
    files: BTreeMap<Names, PendingFile>,
}

/// A file a pending write puts in place: the file-store object it copies, and its size.
#[derive(Clone, Debug, PartialEq, Eq)]
struct PendingFile {
    key: String,
    size: u64,
}

/// What the guest finds at a path, the pending writes over the saved disk.
enum Found<'a> {
    Disk(Inode),
    File(&'a PendingFile),
    /// A directory a pending write creates.
    Directory,
    Missing,
}

/// How a read is answered offline.
#[derive(Debug, PartialEq, Eq)]
enum Read {
    Refused(FileError),
    /// A pending write's file.
    Pending(PendingFile),
    /// The saved disk's regular file, this many bytes long.
    Disk(u64),
}

impl PendingWrites {
    /// Records the write answered offline that puts the object `key`, `size` bytes long, at
    /// `path`, the guest path the request named.
    ///
    /// # Assumptions
    /// - The write was answered offline, so [`names`] accepted its path.
    pub(super) fn insert(&mut self, path: &str, key: String, size: u64) {
        let names = names(path).expect("A write answered offline has a plain path");
        self.files.insert(names, PendingFile { key, size });
    }

    /// What the guest finds at the first `end` names of `names`, given `walk`, the saved disk's
    /// inodes along it.
    fn find(&self, names: &[String], walk: &[Inode], end: usize) -> Found<'_> {
        let prefix = &names[..end];
        if let Some(file) = self.files.get(prefix) {
            return Found::File(file);
        }
        if let Some(inode) = walk.get(end) {
            return Found::Disk(*inode);
        }
        let below = self
            .files
            .keys()
            .any(|path| path.len() > end && path.starts_with(prefix));
        if below {
            Found::Directory
        } else {
            Found::Missing
        }
    }

    /// How the guest's `read_file` of `names` ends, or `None` when only the guest can say.
    /// Every directory on the way is searched before the file is opened, as `files.py` does.
    fn read(&self, names: &[String], walk: &[Inode]) -> Option<Read> {
        for end in 0..names.len() {
            match self.find(names, walk, end) {
                Found::Missing => return Some(Read::Refused(FileError::Missing)),
                Found::File(_) => return Some(Read::Refused(FileError::NotDirectory)),
                Found::Directory => {}
                Found::Disk(inode) => match directory(inode)? {
                    Ok(()) => {}
                    Err(FileError::PermissionDenied) => {
                        return Some(Read::Refused(FileError::SearchDenied));
                    }
                    Err(refused) => return Some(Read::Refused(refused)),
                },
            }
        }

        Some(match self.find(names, walk, names.len()) {
            Found::Missing => Read::Refused(FileError::Missing),
            Found::File(file) => Read::Pending(file.clone()),
            Found::Directory => Read::Refused(FileError::IsDirectory),
            Found::Disk(inode) if !inode.ordinary => return None,
            Found::Disk(inode) => match inode.kind {
                InodeKind::Symlink => return None,
                InodeKind::Directory => Read::Refused(FileError::IsDirectory),
                InodeKind::Other => Read::Refused(FileError::NotRegularFile),
                InodeKind::Regular => match inode.allows(Access::Read)? {
                    true => Read::Disk(inode.size),
                    false => Read::Refused(FileError::PermissionDenied),
                },
            },
        })
    }

    /// How the guest's `write_file` of `names` ends, space aside, or `None` when only the
    /// guest can say. As `files.py` does, it creates the missing directories on the way, then
    /// refuses a directory at the path, then stages the file in its directory and renames it
    /// into place.
    fn write(&self, names: &[String], walk: &[Inode]) -> Option<Result<(), FileError>> {
        let Some(parent) = names.len().checked_sub(1) else {
            return Some(Err(FileError::IsDirectory));
        };
        // Whether the deepest directory found so far is a saved one the user may not write.
        let mut writable = true;
        let mut sticky = false;
        for end in 0..=parent {
            match self.find(names, walk, end) {
                Found::Missing if !writable => return Some(Err(FileError::PermissionDenied)),
                // The write creates it and everything below, all the user's.
                Found::Missing => break,
                Found::File(_) => return Some(Err(FileError::NotDirectory)),
                Found::Directory => (writable, sticky) = (true, false),
                Found::Disk(inode) => {
                    // Refusals that searching would turn into another error need the guest.
                    match directory(inode)? {
                        Ok(()) => {}
                        Err(FileError::PermissionDenied) => return None,
                        Err(refused) => return Some(Err(refused)),
                    }
                    writable = inode.allows(Access::Write)?;
                    sticky = inode.mode & 0o1000 != 0;
                }
            }
        }

        match self.find(names, walk, names.len()) {
            // The guest writes through a symbolic link, to wherever it leads.
            Found::Disk(inode) if inode.kind == InodeKind::Symlink => None,
            Found::Directory => Some(Err(FileError::IsDirectory)),
            Found::Disk(inode) if inode.kind == InodeKind::Directory => {
                Some(Err(FileError::IsDirectory))
            }
            _ if !writable => Some(Err(FileError::PermissionDenied)),
            Found::Missing | Found::File(_) => Some(Ok(())),
            // A sticky directory lets only a file's owner replace it, and the new file keeps
            // the old one's mode, which must still let the user read it.
            Found::Disk(inode) => (inode.ordinary
                && inode.kind == InodeKind::Regular
                && !sticky
                && inode.mode & 0o400 != 0)
                .then_some(Ok(())),
        }
    }

    /// Whether the saved disk, with `free` left, has room for every pending file and one more
    /// `size` bytes long, with a wide margin: a pending write that replaces a file frees
    /// nothing until it lands.
    fn fits(&self, free: FreeSpace, size: u64) -> bool {
        let files = self.files.len() as u64 + 1;
        let bytes = self.files.values().map(|file| file.size).sum::<u64>() + size;

        free.bytes >= bytes + SPACE_MARGIN && free.inodes >= files + INODE_MARGIN
    }
}

/// Whether the user may pass through `inode` as a directory on the way to a path: `Ok`, or
/// the refusal, with `PermissionDenied` when it may not be searched. `None` when only the
/// guest can say.
fn directory(inode: Inode) -> Option<Result<(), FileError>> {
    if !inode.ordinary {
        return None;
    }

    match inode.kind {
        InodeKind::Symlink => None,
        InodeKind::Regular | InodeKind::Other => Some(Err(FileError::NotDirectory)),
        InodeKind::Directory => Some(match inode.allows(Access::Search)? {
            true => Ok(()),
            false => Err(FileError::PermissionDenied),
        }),
    }
}

/// The names of the guest path `path` below the workspace directory, or `None` unless it is
/// plainly there: a relative path, or one under [`GUEST_WORKSPACE`], with no `.` or `..`, no
/// trailing slash, and no name too long or holding a newline or NUL.
fn names(path: &str) -> Option<Names> {
    let relative = match path.strip_prefix(GUEST_WORKSPACE) {
        Some("") => "",
        Some(rest) => rest.strip_prefix('/')?,
        None if path.starts_with('/') => return None,
        None if path.is_empty() => return None,
        None => path,
    };
    if relative.ends_with('/') {
        return None;
    }

    relative
        .split('/')
        .filter(|name| !name.is_empty())
        .map(|name| {
            let plain = name != "."
                && name != ".."
                && name.len() <= LONGEST_NAME
                && !name.contains(['\n', '\0']);
            plain.then(|| name.to_owned())
        })
        .collect()
}

/// Answers a file read or write from the saved `disk` and the `pending` writes, or returns
/// `None` when the request needs the VM. An answered write joins `pending`.
///
/// # Assumptions
/// - Nothing changes `disk` while the workspace is hibernated.
///
/// # Errors
/// - `debugfs` or the file store fails, or a host temporary file can't be made.
pub(super) async fn answer(
    disk: &OfflineDisk,
    store: &dyn FileStore,
    pending: &mut PendingWrites,
    tool: &WorkspaceTool,
) -> Result<Option<WorkspaceResult>> {
    Ok(match tool {
        WorkspaceTool::ReadFile { path } => {
            let Some(names) = names(path) else {
                return Ok(None);
            };
            let walk = disk.walk(&names).await?;
            match pending.read(&names, &walk) {
                None => None,
                Some(Read::Refused(refused)) => Some(WorkspaceResult::FileError(refused)),
                Some(Read::Pending(file)) => Some(WorkspaceResult::File {
                    key: file.key,
                    size: file.size,
                }),
                Some(Read::Disk(size)) => {
                    let file = NamedTempFile::new()?;
                    disk.copy_out(&names, size, file.path()).await?;
                    Some(stored(store, file.path()).await?)
                }
            }
        }
        WorkspaceTool::WriteFile { path, key } => {
            let Some(names) = names(path) else {
                return Ok(None);
            };
            let walk = disk.walk(&names).await?;
            match pending.write(&names, &walk) {
                None => None,
                Some(Err(refused)) => Some(WorkspaceResult::FileError(refused)),
                Some(Ok(())) => {
                    let size = object_size(store, key).await?;
                    if !pending.fits(disk.free_space().await?, size) {
                        return Ok(None);
                    }
                    pending.insert(path, key.clone(), size);
                    Some(WorkspaceResult::Written)
                }
            }
        }
        _ => None,
    })
}

/// The size of the file-store object `key`.
///
/// # Errors
/// - The file store or a host temporary file fails.
pub(super) async fn object_size(store: &dyn FileStore, key: &str) -> Result<u64> {
    let staging = tempfile::tempdir()?;
    let file = staging.path().join("object");
    store.get_file(&ObjectKey::new(key)?, &file).await?;

    Ok(tokio::fs::metadata(&file).await?.len())
}
