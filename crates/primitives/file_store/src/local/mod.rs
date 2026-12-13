//! A file store on a directory of this host, for tests and for a single host.

#[cfg(test)]
mod tests;

use std::fs::{self, File};
use std::io::{self, Cursor, ErrorKind, Read};
use std::path::{Component, Path, PathBuf};
use std::{env, panic};

use clap::Args;
use serde::Serialize;
use serde::de::DeserializeOwned;
use tempfile::NamedTempFile;
use tokio::task::spawn_blocking;

use super::{FileStore, StoreFault};

/// A file store on a directory: `files/` holds each file at its key's path, and
/// `incoming/` holds a put's copy until it's whole, so `files/` only ever has
/// whole files. Its field is also a command-line option.
#[derive(Args)]
pub struct LocalFileStore {
    /// The directory the file store keeps its files in, which its first put
    /// makes.
    #[arg(
        id = "file_store",
        long = "file-store",
        env = "HAAS_FILE_STORE",
        value_name = "DIRECTORY"
    )]
    root: PathBuf,
}

impl LocalFileStore {
    /// The store in `root`, which its first put makes.
    pub fn open(root: PathBuf) -> LocalFileStore {
        LocalFileStore { root }
    }

    pub fn from_env() -> LocalFileStore {
        let root =
            env::var("HAAS_FILE_STORE").expect("HAAS_FILE_STORE names the file store's directory");

        LocalFileStore::open(root.into())
    }

    /// Where the file under `key` is.
    fn path(&self, key: &str) -> PathBuf {
        let relative = Path::new(key)
            .components()
            .all(|part| matches!(part, Component::Normal(_)));
        assert!(relative, "A key is a relative path: {key}");

        self.root.join("files").join(key)
    }

    async fn put_contents<Contents: Read>(
        &self,
        key: &str,
        open: impl FnOnce() -> io::Result<Contents> + Send + 'static,
    ) -> Result<(), StoreFault> {
        let incoming = self.root.join("incoming");

        self.place(key, move |to| {
            fs::create_dir_all(&incoming)?;
            copy_whole(open()?, to, &incoming)
        })
        .await
    }

    /// Puts a file under `key` with `make`, which makes the whole file at the
    /// path it's given, or nothing. The file's name survives a crash once
    /// this returns.
    async fn place(
        &self,
        key: &str,
        make: impl FnOnce(&Path) -> io::Result<()> + Send + 'static,
    ) -> Result<(), StoreFault> {
        let (root, to) = (self.root.clone(), self.path(key));

        blocking(move || {
            fs::create_dir_all(to.parent().expect("A key's file is in a directory"))?;
            make(&to)?;

            // Syncing each directory up to the root keeps the new name, and any new
            // directory on its way, through a crash.
            let directories = to.ancestors().skip(1);
            for directory in directories.take_while(|directory| directory.starts_with(&root)) {
                File::open(directory)?.sync_all()?;
            }

            Ok(())
        })
        .await
    }
}

impl FileStore for LocalFileStore {
    async fn put(&self, key: &str, from: &Path) -> Result<(), StoreFault> {
        let from = from.to_path_buf();

        self.put_contents(key, move || File::open(from)).await
    }

    async fn fetch(&self, key: &str, to: &Path) -> Result<(), StoreFault> {
        let (from, to) = (self.path(key), to.to_path_buf());

        blocking(move || {
            let directory = to.parent().expect("A fetch writes into a directory");
            copy_whole(File::open(from)?, &to, directory)
        })
        .await
    }

    /// Links the file under `from` to `to`, since a stored file never changes,
    /// so the copy takes no time or space.
    async fn copy(&self, from: &str, to: &str) -> Result<(), StoreFault> {
        let from = self.path(from);

        self.place(to, move |to| match fs::hard_link(&from, to) {
            Err(error) if error.kind() == ErrorKind::AlreadyExists => {
                panic!("A file is never written over: {}", to.display())
            }
            linked => linked,
        })
        .await
    }

    async fn put_object(
        &self,
        key: &str,
        object: &(impl Serialize + Sync),
    ) -> Result<(), StoreFault> {
        let serialized = rmp_serde::to_vec_named(object).expect("An object is msgpack");

        self.put_contents(key, move || Ok(Cursor::new(serialized)))
            .await
    }

    async fn fetch_object<Object: DeserializeOwned>(
        &self,
        key: &str,
    ) -> Result<Object, StoreFault> {
        let path = self.path(key);
        let serialized = blocking(move || fs::read(path)).await?;

        Ok(rmp_serde::from_slice(&serialized).expect("An object is what was put under its key"))
    }

    async fn contains(&self, key: &str) -> Result<bool, StoreFault> {
        let path = self.path(key);

        blocking(move || path.try_exists()).await
    }

    /// Deletes the file under `key`, then each of the key's folders that it
    /// leaves empty, up to but not including its first, like `checkpoint`,
    /// which other keys are put under at the same time.
    async fn delete(&self, key: &str) -> Result<(), StoreFault> {
        let path = self.path(key);
        let first_folder = Path::new(key).iter().next().expect("A key isn't empty");
        let first = self.root.join("files").join(first_folder);

        blocking(move || {
            match fs::remove_file(&path) {
                Err(error) if error.kind() == ErrorKind::NotFound => {}
                removed => removed?,
            }

            let folders = path.ancestors().skip(1);
            for folder in
                folders.take_while(|folder| folder.starts_with(&first) && *folder != first)
            {
                match fs::remove_dir(folder) {
                    Err(error)
                        if matches!(
                            error.kind(),
                            ErrorKind::DirectoryNotEmpty | ErrorKind::NotFound
                        ) =>
                    {
                        break;
                    }
                    removed => removed?,
                }
            }

            Ok(())
        })
        .await
    }

    async fn list(&self, prefix: &str) -> Result<Vec<String>, StoreFault> {
        let (files, directory) = (self.root.join("files"), self.path(prefix));

        blocking(move || {
            let mut keys = Vec::new();
            keys_under(&files, &directory, &mut keys)?;
            keys.sort();

            Ok(keys)
        })
        .await
    }
}

/// Runs `call` on a thread that may block, its failure a fault of the store.
async fn blocking<T: Send + 'static>(
    call: impl FnOnce() -> io::Result<T> + Send + 'static,
) -> Result<T, StoreFault> {
    match spawn_blocking(call).await {
        Ok(done) => done.map_err(|_| StoreFault),
        Err(failed) => panic::resume_unwind(failed.into_panic()),
    }
}

/// Copies `from` to `to`, where no file is yet, through a temporary file in
/// `through`, which is on `to`'s file system. The copy is synced before it's
/// named `to`, so `to` is the whole file or nothing, even after a crash.
fn copy_whole(mut from: impl Read, to: &Path, through: &Path) -> io::Result<()> {
    let mut copy = NamedTempFile::new_in(through)?;
    io::copy(&mut from, copy.as_file_mut())?;
    copy.as_file().sync_all()?;

    match copy.persist_noclobber(to) {
        Ok(_) => Ok(()),
        Err(failed) if failed.error.kind() == ErrorKind::AlreadyExists => {
            panic!("A file is never written over: {}", to.display())
        }
        Err(failed) => Err(failed.error),
    }
}

/// Adds the key of every file under `directory` to `keys`, where `files` holds
/// the store's files.
fn keys_under(files: &Path, directory: &Path, keys: &mut Vec<String>) -> io::Result<()> {
    let entries = match fs::read_dir(directory) {
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
        entries => entries?,
    };
    for entry in entries {
        let entry = entry?;
        let path = entry.path();
        if entry.file_type()?.is_dir() {
            keys_under(files, &path, keys)?;
        } else {
            let key = path
                .strip_prefix(files)
                .expect("A file is under the store's files");
            keys.push(key.to_str().expect("A key is UTF-8").to_owned());
        }
    }

    Ok(())
}
