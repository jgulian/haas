use std::{
    fs,
    os::unix::fs::{FileExt, MetadataExt},
    path::Path,
};

use anyhow::Result;
use bytes::Bytes;
use haas::file_store::{FileStore, LocalFileStore, ObjectKey};

fn key(key: &str) -> ObjectKey {
    ObjectKey::new(key).unwrap()
}

#[test]
fn keys_reject_empty_hidden_and_parent_segments() {
    for bad in [
        "",
        "/a",
        "a/",
        "a//b",
        "a/./b",
        "a/../b",
        ".partial-x",
        "a/.b",
        "a\0b",
    ] {
        assert!(ObjectKey::new(bad).is_err(), "{bad:?}");
    }
    assert_eq!(
        key("workspaces/7/disks/os-3.qcow2").as_str(),
        "workspaces/7/disks/os-3.qcow2"
    );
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
    assert!(store.get_bytes(&key("missing")).await.is_err());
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
    assert!(
        store.get_file(&disk, &downloaded).await.is_err(),
        "a download never replaces a file"
    );
    assert!(
        store
            .get_file(&key("missing"), &root.path().join("x"))
            .await
            .is_err()
    );

    Ok(())
}

#[tokio::test]
async fn files_from_another_filesystem_are_copied_sparsely() -> Result<()> {
    let root = tempfile::tempdir()?;
    let other = tempfile::tempdir_in("/dev/shm")?;
    assert_ne!(
        fs::metadata(root.path())?.dev(),
        fs::metadata(other.path())?.dev(),
        "the test needs two filesystems"
    );
    let store = LocalFileStore::open(root.path().join("store"))?;
    let source = other.path().join("workspace-1.raw");
    let file = fs::File::create(&source)?;
    file.set_len(64 << 20)?;
    file.write_all_at(b"data", 32 << 20)?;
    let disk = key("workspaces/1/disks/workspace-1.raw");

    store.put_file(&disk, &source).await?;
    let stored = root.path().join("store/workspaces/1/disks/workspace-1.raw");
    assert_ne!(inode(&stored)?, inode(&source)?);
    assert!(
        fs::read(&stored)? == fs::read(&source)?,
        "the stored copy differs"
    );
    assert!(
        fs::metadata(&stored)?.blocks() * 512 < 1 << 20,
        "holes stay holes"
    );

    let downloaded = other.path().join("cache/workspace-1.raw");
    store.get_file(&disk, &downloaded).await?;
    assert!(
        fs::read(&downloaded)? == fs::read(&source)?,
        "the download differs"
    );
    assert_eq!(
        store.list(&key("workspaces/1")).await?,
        [disk],
        "no temporary files are left behind"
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
