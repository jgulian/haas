mod debugfs;
mod drive;

use std::{fs::File, io, os::unix::fs::FileExt, path::Path};

use rustix::{
    fs::{SeekFrom, ioctl_ficlone, seek},
    io::Errno,
};

pub(super) use self::drive::Drive;
use crate::domain::DomainFault;

// File system utilities: copying a file the way `cp --reflink=auto --sparse=always` does, as a
// reflink where the file system allows and otherwise keeping the source's holes. Nothing we
// depend on does this: std's `fs::copy` uses `copy_file_range`, which writes holes out as zeros.

/// How much of a file is copied at once.
const CHUNK: usize = 1024 * 1024;

/// Copies `source` into the new file `target`, keeping holes.
pub(super) fn copy_file(source: &Path, target: &Path) -> Result<(), DomainFault> {
    let from = File::open(source)
        .map_err(|error| DomainFault(format!("{}: {error}", source.display())))?;
    let to = File::create_new(target)
        .map_err(|error| DomainFault(format!("{}: {error}", target.display())))?;
    if ioctl_ficlone(&to, &from).is_ok() {
        return Ok(());
    }

    let length = from
        .metadata()
        .map_err(|error| DomainFault(format!("{}: {error}", source.display())))?
        .len();
    to.set_len(length)
        .map_err(|error| DomainFault(format!("{}: {error}", target.display())))?;
    copy_data(&from, &to).map_err(|error| DomainFault(format!("{}: {error}", target.display())))
}

/// Writes what `from` holds into `to` at the same offsets, skipping `from`'s holes, which `to`
/// already reads as zeros.
pub(super) fn copy_data(from: &File, to: &File) -> io::Result<()> {
    let length = from.metadata()?.len();
    let mut buffer = vec![0; CHUNK];
    let mut offset = 0;
    while offset < length {
        let start = match seek(from, SeekFrom::Data(offset)) {
            Ok(start) => start,
            Err(Errno::NXIO) => break,
            Err(errno) => return Err(errno.into()),
        };
        let end = seek(from, SeekFrom::Hole(start))?;
        for at in (start..end).step_by(CHUNK) {
            let chunk = &mut buffer[..(end - at).min(CHUNK as u64) as usize];
            from.read_exact_at(chunk, at)?;
            to.write_all_at(chunk, at)?;
        }
        offset = end;
    }

    Ok(())
}
