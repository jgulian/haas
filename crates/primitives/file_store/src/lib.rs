//! Where durable, immutable files live. It's shaped like an object store: whole
//! files go in and come out by key.

pub mod local;
pub mod s3;
pub mod uploads;

use std::io::{self, ErrorKind};
use std::path::{Component, Path};

use serde::Serialize;
use serde::de::DeserializeOwned;
use tempfile::NamedTempFile;

/// Whole files, by key. A key is a relative path like `workspaces/<id>/<file>`,
/// and it's put once, so the file under it never changes.
pub trait FileStore: Send + Sync {
    /// Stores a copy of the file at `from` under `key`, which isn't put yet.
    /// Once it returns, the file survives a crash.
    fn put(&self, key: &str, from: &Path) -> impl Future<Output = Result<(), StoreFault>> + Send;

    /// Copies the file under `key` to `to`, where no file is yet.
    fn fetch(&self, key: &str, to: &Path) -> impl Future<Output = Result<(), StoreFault>> + Send;

    /// Stores a copy of the file under `from` under `to`, which isn't put yet.
    /// Once it returns, the copy survives a crash.
    fn copy(&self, from: &str, to: &str) -> impl Future<Output = Result<(), StoreFault>> + Send;

    fn contains(&self, key: &str) -> impl Future<Output = Result<bool, StoreFault>> + Send;

    /// Deletes the file under `key`, if there is one.
    fn delete(&self, key: &str) -> impl Future<Output = Result<(), StoreFault>> + Send;

    /// Every key under `prefix`, a key's leading directories like
    /// `workspaces/<id>`, in order.
    fn list(&self, prefix: &str) -> impl Future<Output = Result<Vec<String>, StoreFault>> + Send;

    fn put_object(
        &self,
        key: &str,
        object: &(impl Serialize + Sync),
    ) -> impl Future<Output = Result<(), StoreFault>> + Send;

    fn fetch_object<Object: DeserializeOwned>(
        &self,
        key: &str,
    ) -> impl Future<Output = Result<Object, StoreFault>> + Send;
}

/// A failure on the store's side.
#[derive(Debug)]
pub struct StoreFault;

/// Store keys are paths relative to the store's root.
fn check_key(key: &str) {
    let relative = Path::new(key)
        .components()
        .all(|part| matches!(part, Component::Normal(_)));
    assert!(relative, "A key is a relative path: {key}");
}

/// Publishes a complete, synced download or local write without replacing an existing file.
fn publish(copy: NamedTempFile, to: &Path) -> io::Result<()> {
    match copy.persist_noclobber(to) {
        Ok(_) => Ok(()),
        Err(failed) if failed.error.kind() == ErrorKind::AlreadyExists => {
            panic!("A file is never written over: {}", to.display())
        }
        Err(failed) => Err(failed.error),
    }
}

/// Both stores use named MessagePack fields for saved objects.
fn serialize(object: &impl Serialize) -> Vec<u8> {
    rmp_serde::to_vec_named(object).expect("An object is msgpack")
}

/// Reads an object written by [`serialize`].
fn deserialize<Object: DeserializeOwned>(bytes: &[u8]) -> Object {
    rmp_serde::from_slice(bytes).expect("An object is what was put under its key")
}
