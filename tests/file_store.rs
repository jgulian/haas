use std::{fs, io::ErrorKind, os::unix::fs::MetadataExt, path::Path};

use anyhow::Result;
use bytes::Bytes;
use haas::file_store::{FileStore, LocalFileStore, ObjectKey};

fn key(key: &str) -> ObjectKey {
    ObjectKey::new(key).unwrap()
}

#[tokio::test]
async fn bytes_round_trip_and_a_key_is_never_rewritten() -> Result<()> {
    let root = tempfile::tempdir()?;
    let store = LocalFileStore::open(root.path().join("store"))?;
    let manifest = key("workspaces/1/checkpoints/1/manifest.json");

    store
        .put_bytes(&manifest, Bytes::from_static(b"first"))
        .await?;
    store
        .put_bytes(&manifest, Bytes::from_static(b"second"))
        .await?;
    assert_eq!(
        store.get_bytes(&manifest).await?,
        Bytes::from_static(b"first")
    );
    assert_eq!(
        kind(store.get_bytes(&key("missing")).await),
        ErrorKind::NotFound
    );
    assert!(store.exists(&manifest).await?);
    assert!(!store.exists(&key("missing")).await?);

    Ok(())
}

#[tokio::test]
async fn files_on_one_filesystem_are_linked_not_copied() -> Result<()> {
    let root = tempfile::tempdir()?;
    let store = LocalFileStore::open(root.path().join("store"))?;
    let source = root.path().join("os-1.qcow2");
    fs::write(&source, b"disk")?;
    let disk = key("workspaces/1/disks/os-1.qcow2");

    store.put_file(&disk, &source).await?;
    store.put_file(&disk, &source).await?;
    let downloaded = root.path().join("cache/os-1.qcow2");
    store.get_file(&disk, &downloaded).await?;

    assert_eq!(fs::read(&downloaded)?, b"disk");
    assert_eq!(inode(&downloaded)?, inode(&source)?);
    assert_eq!(
        kind(store.get_file(&disk, &downloaded).await),
        ErrorKind::AlreadyExists,
        "a download never replaces a file"
    );
    assert_eq!(
        kind(
            store
                .get_file(&key("missing"), &root.path().join("x"))
                .await
        ),
        ErrorKind::NotFound
    );

    Ok(())
}

#[tokio::test]
async fn listing_finds_every_key_under_a_prefix_and_deleting_is_idempotent() -> Result<()> {
    let root = tempfile::tempdir()?;
    let store = LocalFileStore::open(root.path().join("store"))?;
    for name in [
        "workspaces/1/archive.tar.gz",
        "workspaces/1/disks/os-1.qcow2",
        "workspaces/1/checkpoints/2/manifest.json",
        "workspaces/2/archive.tar.gz",
    ] {
        store
            .put_bytes(&key(name), Bytes::from_static(b"x"))
            .await?;
    }

    assert_eq!(
        store.list(&key("workspaces/1")).await?,
        [
            key("workspaces/1/archive.tar.gz"),
            key("workspaces/1/checkpoints/2/manifest.json"),
            key("workspaces/1/disks/os-1.qcow2"),
        ]
    );
    assert!(store.list(&key("workspaces/3")).await?.is_empty());

    store.delete(&key("workspaces/1/archive.tar.gz")).await?;
    store.delete(&key("workspaces/1/archive.tar.gz")).await?;
    assert_eq!(store.list(&key("workspaces/1")).await?.len(), 2);

    Ok(())
}

fn inode(path: &Path) -> Result<u64> {
    Ok(fs::metadata(path)?.ino())
}

/// The kind of I/O error `result` failed with.
fn kind<T>(result: Result<T>) -> ErrorKind {
    let Err(error) = result else {
        panic!("the call succeeded");
    };
    error
        .downcast_ref::<std::io::Error>()
        .unwrap_or_else(|| panic!("not an I/O error: {error:#}"))
        .kind()
}
