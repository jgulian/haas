use std::os::unix::fs::{FileExt, MetadataExt};

use super::*;

#[test]
fn a_sparse_copy_keeps_content_and_holes() -> io::Result<()> {
    let directory = tempfile::tempdir()?;
    let source_path = directory.path().join("source");
    let source = File::create(&source_path)?;
    let length = 64 << 20;
    source.set_len(length)?;
    source.write_all_at(b"start", 0)?;
    source.write_all_at(&vec![7; 3 << 19], 8 << 20)?;
    source.write_all_at(b"end", length - 3)?;
    source.sync_all()?;

    let destination_path = directory.path().join("destination");
    copy_sparse(
        &File::open(&source_path)?,
        &File::create(&destination_path)?,
    )?;

    assert!(
        fs::read(&destination_path)? == fs::read(&source_path)?,
        "the copy differs from the source"
    );
    let allocated = fs::metadata(&destination_path)?.blocks() * 512;
    assert!(
        allocated < 4 << 20,
        "{allocated} bytes allocated for a 64 MiB file with about 1.5 MiB of data"
    );

    Ok(())
}
