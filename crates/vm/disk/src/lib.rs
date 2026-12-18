mod debugfs;
mod drive;
mod oci_image;
mod saved_image;

use std::ffi::OsStr;
use std::fs::File;
use std::io;
use std::ops::Range;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::FileExt;
use std::path::{Component, Path, PathBuf};

use rustix::fs::{SeekFrom, ioctl_ficlone, seek};
use rustix::io::Errno;

pub use self::drive::Drive;
pub use self::oci_image::build_oci_root;
pub use self::saved_image::SavedImage;
use domain::Fault;

// What a workspace archive or an OCI image, both uploads nobody checked,
// unpacks to on a disk.

/// The most an upload unpacks to, counting [`ENTRY_BYTES`] for each entry on
/// top of its bytes, so a small upload can't fill the worker's disk or memory.
const UNPACKED_LIMIT: u64 = 8 * 1024 * 1024 * 1024;

/// What an upload's entry counts toward [`UNPACKED_LIMIT`] besides its bytes.
const ENTRY_BYTES: u64 = 4096;

/// `unpacked`, what an upload unpacked to so far, with an entry of `size`
/// bytes more, or `None` past [`UNPACKED_LIMIT`].
fn unpacked_with(unpacked: u64, size: u64) -> Option<u64> {
    let unpacked = unpacked.checked_add(ENTRY_BYTES)?.checked_add(size)?;

    (unpacked <= UNPACKED_LIMIT).then_some(unpacked)
}

/// The room on an ext4 disk for `entries` entries holding `bytes` bytes of
/// files: a quarter more than the bytes for ext4's own blocks, and 8 KiB for
/// each entry's inode and last block.
fn room(bytes: u64, entries: u64) -> u64 {
    bytes / 4 * 5 + entries * 8192
}

/// The upload entry `name` as a path relative to the root it unpacks into,
/// which the empty path is, or `None` when it leaves that root through a `..`
/// or has a NUL, which no file name on a disk has. A leading `/` is dropped.
fn inside_root(name: &[u8]) -> Option<PathBuf> {
    if name.contains(&0) {
        return None;
    }

    let mut path = PathBuf::new();
    for component in Path::new(OsStr::from_bytes(name)).components() {
        match component {
            Component::Normal(part) => path.push(part),
            Component::RootDir | Component::CurDir => {}
            Component::ParentDir | Component::Prefix(_) => return None,
        }
    }

    Some(path)
}

// File system utilities: copying a file the way `cp --reflink=auto
// --sparse=always` does, as a reflink where the file system allows and
// otherwise keeping the source's holes, and finding the parts of a file that
// hold data. Nothing we depend on does this: std's `fs::copy` uses
// `copy_file_range`, which writes holes out as zeros.

/// How much of a file is copied at once.
const CHUNK: usize = 1024 * 1024;

/// Copies `source` into the new file `target`, keeping holes.
pub fn copy_file(source: &Path, target: &Path) -> Result<(), Fault> {
    let from = File::open(source).map_err(|_| Fault::Domain("copy: Opening the source failed"))?;
    let to =
        File::create_new(target).map_err(|_| Fault::Domain("copy: Making the target failed"))?;
    if ioctl_ficlone(&to, &from).is_ok() {
        return Ok(());
    }

    let length = from
        .metadata()
        .map_err(|_| Fault::Domain("copy: Reading the source's metadata failed"))?
        .len();
    to.set_len(length)
        .map_err(|_| Fault::Domain("copy: Sizing the target failed"))?;
    copy_data(&from, &to).map_err(|_| Fault::Domain("copy: Copying the data failed"))
}

/// Writes what `from` holds into `to` at the same offsets, skipping `from`'s
/// holes, which `to` already reads as zeros.
fn copy_data(from: &File, to: &File) -> io::Result<()> {
    let mut buffer = vec![0; CHUNK];
    for range in data_ranges(from)? {
        for at in range.clone().step_by(CHUNK) {
            let chunk = &mut buffer[..(range.end - at).min(CHUNK as u64) as usize];
            from.read_exact_at(chunk, at)?;
            to.write_all_at(chunk, at)?;
        }
    }

    Ok(())
}

/// The byte ranges of `file` that hold data, in order, as `SEEK_DATA` and
/// `SEEK_HOLE` find them. Everything else is a hole, which reads as zeros.
fn data_ranges(file: &File) -> io::Result<Vec<Range<u64>>> {
    let length = file.metadata()?.len();
    let mut ranges = Vec::new();
    let mut offset = 0;
    while offset < length {
        let start = match seek(file, SeekFrom::Data(offset)) {
            Ok(start) => start,
            Err(Errno::NXIO) => break,
            Err(errno) => return Err(errno.into()),
        };
        let end = seek(file, SeekFrom::Hole(start))?;
        ranges.push(start..end);
        offset = end;
    }

    Ok(ranges)
}
