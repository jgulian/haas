mod debugfs;
mod drive;
mod saved_image;

use std::fs::File;
use std::io;
use std::ops::Range;
use std::os::unix::fs::FileExt;
use std::path::Path;

use rustix::fs::{SeekFrom, ioctl_ficlone, seek};
use rustix::io::Errno;

pub use self::drive::Drive;
pub use self::saved_image::SavedImage;
use domain::Fault;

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
