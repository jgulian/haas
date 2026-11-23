//! Where durable, immutable files live. It's shaped like an object store: whole files go in and
//! come out by key.

pub mod local;

use std::{io, path::Path};

use serde::{Serialize, de::DeserializeOwned};

/// Whole files, by key. A key is a relative path like `workspaces/<id>/<file>`, and it's put
/// once, so the file under it never changes.
pub trait FileStore: Send + Sync {
    /// Stores a copy of the file at `from` under `key`, which isn't put yet. Once it returns, the
    /// file survives a crash.
    fn put(&self, key: &str, from: &Path) -> impl Future<Output = Result<(), StoreFault>> + Send;

    /// Copies the file under `key` to `to`, where no file is yet.
    fn fetch(&self, key: &str, to: &Path) -> impl Future<Output = Result<(), StoreFault>> + Send;

    /// Stores a copy of the file under `from` under `to`, which isn't put yet. Once it returns,
    /// the copy survives a crash.
    fn copy(&self, from: &str, to: &str) -> impl Future<Output = Result<(), StoreFault>> + Send;

    fn contains(&self, key: &str) -> impl Future<Output = Result<bool, StoreFault>> + Send;

    /// Deletes the file under `key`, if there is one.
    fn delete(&self, key: &str) -> impl Future<Output = Result<(), StoreFault>> + Send;

    /// Every key under `prefix`, a key's leading directories like `workspaces/<id>`, in order.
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

/// A failure on the store's side, with the key or prefix of the call it failed.
#[derive(Debug)]
pub struct StoreFault {
    key: String,
    error: io::Error,
}
