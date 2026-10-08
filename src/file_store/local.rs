//! A [`FileStore`] in a local directory whose paths mirror the keys. On one filesystem,
//! uploads and downloads are hard links: atomic, and free of copying. Across filesystems they
//! copy only a sparse file's data into an unnamed file (`O_TMPFILE`), then link it into place,
//! so a crash mid-write leaves nothing behind.
//! Linux only: it relies on `O_TMPFILE`, `/proc/self/fd` and `SEEK_DATA`/`SEEK_HOLE`.

#[cfg(test)]
mod tests;

#[cfg(not(target_os = "linux"))]
compile_error!("LocalFileStore relies on Linux-only file APIs");

use std::{
    fs::{self, File},
    io::{self, ErrorKind, Read, Seek, Write},
    os::fd::AsRawFd,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result};
use async_trait::async_trait;
use bytes::Bytes;
use rustix::{
    fs::{AtFlags, CWD, Mode, OFlags, SeekFrom, linkat, open, seek},
    io::Errno,
};
use tokio::task::spawn_blocking;

use super::{FileStore, ObjectKey};

/// A store rooted at a directory. It owns everything under that directory.
pub struct LocalFileStore {
    root: PathBuf,
}

impl LocalFileStore {
    /// Opens the store rooted at `root`, creating the directory if needed.
    ///
    /// # Errors
    /// - The directory can't be created.
    pub fn open(root: impl Into<PathBuf>) -> Result<Self> {
        let root = root.into();
        fs::create_dir_all(&root)
            .with_context(|| format!("Create file store {}", root.display()))?;

        Ok(Self { root })
    }

    fn path(&self, key: &ObjectKey) -> PathBuf {
        self.root.join(key.as_str())
    }

    /// Adds every object below `directory` to `keys`.
    fn walk(root: &Path, directory: &Path, keys: &mut Vec<ObjectKey>) -> Result<()> {
        let entries = match fs::read_dir(directory) {
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
            entries => entries?,
        };
        for entry in entries {
            let entry = entry?;
            if entry.file_name().as_encoded_bytes().starts_with(b".") {
                continue;
            }

            let path = entry.path();
            if entry.file_type()?.is_dir() {
                Self::walk(root, &path, keys)?;
            } else {
                let relative = path.strip_prefix(root)?;
                let key = relative.to_str().context("Object paths are UTF-8")?;
                keys.push(ObjectKey::new(key)?);
            }
        }

        Ok(())
    }
}

#[async_trait]
impl FileStore for LocalFileStore {
    async fn put_file(&self, key: &ObjectKey, source: &Path) -> Result<()> {
        let source = source.to_owned();
        let destination = self.path(key);
        spawn_blocking(move || Placement::Store.place(&source, &destination))
            .await?
            .with_context(|| format!("Store {key}"))
    }

    async fn put_bytes(&self, key: &ObjectKey, bytes: Bytes) -> Result<()> {
        let destination = self.path(key);
        spawn_blocking(move || -> io::Result<()> {
            let parent = create_parent(&destination)?;
            let mut unnamed = unnamed_file(parent)?;
            unnamed.write_all(&bytes)?;
            Placement::Store.link(&unnamed, &destination)?;

            sync_directory(parent)
        })
        .await?
        .with_context(|| format!("Store {key}"))
    }

    async fn get_file(&self, key: &ObjectKey, destination: &Path) -> Result<()> {
        let source = self.path(key);
        let destination = destination.to_owned();
        spawn_blocking(move || Placement::Download.place(&source, &destination))
            .await?
            .with_context(|| format!("Fetch {key}"))
    }

    async fn get_bytes(&self, key: &ObjectKey) -> Result<Bytes> {
        let bytes = tokio::fs::read(self.path(key))
            .await
            .with_context(|| format!("Fetch {key}"))?;

        Ok(Bytes::from(bytes))
    }

    async fn exists(&self, key: &ObjectKey) -> Result<bool> {
        Ok(tokio::fs::try_exists(self.path(key))
            .await
            .with_context(|| format!("Look up {key}"))?)
    }

    async fn list(&self, prefix: &ObjectKey) -> Result<Vec<ObjectKey>> {
        let root = self.root.clone();
        let directory = self.path(prefix);
        let mut keys = spawn_blocking(move || {
            let mut keys = Vec::new();
            Self::walk(&root, &directory, &mut keys)?;
            Ok::<_, anyhow::Error>(keys)
        })
        .await?
        .with_context(|| format!("List {prefix}"))?;
        keys.sort();

        Ok(keys)
    }

    async fn delete(&self, key: &ObjectKey) -> Result<()> {
        match tokio::fs::remove_file(self.path(key)).await {
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
            result => result.with_context(|| format!("Delete {key}")),
        }
    }
}

/// Where a file lands. A stored object is written once and must be durable; a downloaded file
/// must not replace anything, and needs no durability.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Placement {
    Store,
    Download,
}

impl Placement {
    /// Makes `destination` hold `source`'s content: a hard link on one filesystem, otherwise a
    /// sparse copy linked into place.
    fn place(self, source: &Path, destination: &Path) -> io::Result<()> {
        let parent = create_parent(destination)?;
        match linkat(CWD, source, CWD, destination, AtFlags::empty()) {
            Ok(()) => {}
            Err(Errno::EXIST) if self == Self::Store => return Ok(()),
            Err(Errno::XDEV) => {
                let unnamed = unnamed_file(parent)?;
                copy_sparse(&File::open(source)?, &unnamed)?;
                self.link(&unnamed, destination)?;
            }
            Err(error) => return Err(error.into()),
        }

        if self == Self::Store {
            File::open(destination)?.sync_all()?;
            sync_directory(parent)?;
        }

        Ok(())
    }

    /// Gives a filled unnamed file its name without replacing anything. An object that already
    /// exists is kept, since keys are never rewritten.
    fn link(self, file: &File, destination: &Path) -> io::Result<()> {
        if self == Self::Store {
            file.sync_all()?;
        }
        // The documented way to name an `O_TMPFILE` file without extra privileges.
        let path = format!("/proc/self/fd/{}", file.as_raw_fd());
        match linkat(
            CWD,
            path.as_str(),
            CWD,
            destination,
            AtFlags::SYMLINK_FOLLOW,
        ) {
            Ok(()) => Ok(()),
            Err(Errno::EXIST) if self == Self::Store => Ok(()),
            Err(error) => Err(error.into()),
        }
    }
}

/// Copies `source` into the empty `destination`, copying only its data regions, so holes stay
/// holes. Each region goes through `io::copy`, which lets the kernel move the bytes
/// (`copy_file_range` or `sendfile`) where it can.
fn copy_sparse(source: &File, destination: &File) -> io::Result<()> {
    let length = source.metadata()?.len();
    let mut offset = 0;
    while offset < length {
        let start = match seek(source, SeekFrom::Data(offset)) {
            Ok(start) => start,
            // Only a hole remains.
            Err(Errno::NXIO) => break,
            Err(error) => return Err(error.into()),
        };
        // Finding the hole moves the read position, so both files are positioned afterwards.
        let end = seek(source, SeekFrom::Hole(start))?;
        let (mut reader, mut writer) = (source, destination);
        reader.seek(io::SeekFrom::Start(start))?;
        writer.seek(io::SeekFrom::Start(start))?;
        io::copy(&mut reader.take(end - start), &mut writer)?;
        offset = end;
    }

    destination.set_len(length)
}

/// A new file in `directory` with no name, which the kernel frees if it's never linked.
///
/// # Errors
/// - The filesystem doesn't support `O_TMPFILE`.
fn unnamed_file(directory: &Path) -> io::Result<File> {
    let flags = OFlags::TMPFILE | OFlags::RDWR | OFlags::CLOEXEC;
    let file = open(directory, flags, Mode::from_bits_truncate(0o644))?;

    Ok(File::from(file))
}

fn create_parent(path: &Path) -> io::Result<&Path> {
    let parent = path
        .parent()
        .expect("object paths are below the store root");
    fs::create_dir_all(parent)?;

    Ok(parent)
}

fn sync_directory(path: &Path) -> io::Result<()> {
    File::open(path)?.sync_all()
}
