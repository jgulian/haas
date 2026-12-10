use std::fs::{self, File};
use std::os::unix::fs::FileExt;
use std::path::Path;

use super::{BLOCK_BYTES, SavedImage};
use file_store::FileStore;
use file_store::local::LocalFileStore;

#[tokio::test]
async fn a_save_after_a_block_changed_adds_a_layer_of_just_that_block_which_restores_the_image() {
    let scratch = testing::scratch();
    let file_store = LocalFileStore::open(scratch.path().join("store"));
    let image = new_file(&scratch.path().join("image"));
    image.set_len(16 * BLOCK_BYTES as u64).unwrap();
    image.write_all_at(b"first", 0).unwrap();
    image
        .write_all_at(b"fifth", 5 * BLOCK_BYTES as u64)
        .unwrap();
    let first = SavedImage::save(None, "image", &image, "first", scratch.path(), &file_store)
        .await
        .unwrap();

    image
        .write_all_at(b"changed", 5 * BLOCK_BYTES as u64 + 100)
        .unwrap();
    let second = SavedImage::save(
        Some(&first),
        "image",
        &image,
        "second",
        scratch.path(),
        &file_store,
    )
    .await
    .unwrap();
    let restored = new_file(&scratch.path().join("restored"));
    SavedImage::restore(
        "image",
        second.layers(),
        "second",
        scratch.path(),
        &file_store,
        &restored,
    )
    .await
    .unwrap();

    let layers = file_store.list("second").await.unwrap();
    let changes = scratch.path().join("changes");
    file_store.fetch("second/image.1", &changes).await.unwrap();
    assert_eq!(
        layers,
        [
            "second/image.0",
            "second/image.0.hashes",
            "second/image.1",
            "second/image.1.hashes"
        ]
    );
    // The image's length, then the one block's index and contents.
    assert_eq!(
        fs::metadata(changes).unwrap().len(),
        8 + 8 + BLOCK_BYTES as u64
    );
    assert_eq!(
        fs::read(scratch.path().join("restored")).unwrap(),
        fs::read(scratch.path().join("image")).unwrap()
    );
}

/// A new empty file at `path`, open to read and write.
fn new_file(path: &Path) -> File {
    File::options()
        .read(true)
        .write(true)
        .create_new(true)
        .open(path)
        .unwrap()
}
