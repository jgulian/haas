//! Where durable, immutable files live. It's shaped like an object store: whole files go in and
//! come out by key.

pub(crate) mod local;

use std::{io, path::Path};

/// Whole files, by key. A key is a relative path like `workspaces/<id>/<file>`, and it's put
/// once, so the file under it never changes. A put or a fetch leaves the whole file or none of
/// it. A failure of the store's host is a `StoreFault`, and bugs still panic.
pub(crate) trait FileStore {
    /// Stores a copy of the file at `from` under `key`, which isn't put yet. Once it returns, the
    /// file survives a crash.
    async fn put(&self, key: &str, from: &Path) -> Result<(), StoreFault>;

    /// Copies the file under `key` to `to`, where no file is yet.
    async fn fetch(&self, key: &str, to: &Path) -> Result<(), StoreFault>;

    async fn contains(&self, key: &str) -> Result<bool, StoreFault>;

    /// Deletes the file under `key`, if there is one.
    async fn delete(&self, key: &str) -> Result<(), StoreFault>;

    /// Every key under `prefix`, a key's leading directories like `workspaces/<id>`, in order.
    async fn list(&self, prefix: &str) -> Result<Vec<String>, StoreFault>;
}

/// A failure on the store's side, with the key or prefix of the call it failed.
#[derive(Debug)]
pub(crate) struct StoreFault {
    key: String,
    error: io::Error,
}
