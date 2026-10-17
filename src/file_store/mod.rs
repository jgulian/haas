//! Durable storage of immutable files, shaped after an object store: whole files go in and out
//! by key, and nothing is ever rewritten in place. Workspaces run from local copies; the store
//! holds the durable ones. Start at [`FileStore`]; [`LocalFileStore`] keeps it in a directory.

mod local;
#[cfg(test)]
mod tests;

use std::{fmt, path::Path};

use anyhow::{Result, ensure};
use async_trait::async_trait;
use bytes::Bytes;

pub use local::LocalFileStore;

/// A `/`-separated key such as `workspaces/7/disks/os-3.qcow2`. Segments are never empty and
/// never start with `.`, which rules out `.`, `..` and hidden files.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ObjectKey(String);

impl ObjectKey {
    /// # Errors
    /// - A segment is empty or starts with `.`, or the key contains a NUL byte.
    pub fn new(key: impl Into<String>) -> Result<Self> {
        let key = key.into();
        ensure!(
            !key.contains('\0'),
            "Object keys cannot contain NUL: {key:?}"
        );
        ensure!(
            key.split('/')
                .all(|segment| !segment.is_empty() && !segment.starts_with('.')),
            "Object key segments must be non-empty and not start with '.': {key:?}"
        );

        Ok(Self(key))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ObjectKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

/// Durable storage of immutable objects. A key, once written, is never rewritten: writing it
/// again succeeds without changing it, so a retried upload is safe. Every write is whole or
/// absent, never partial.
#[async_trait]
pub trait FileStore: Send + Sync {
    /// Uploads a local file.
    ///
    /// # Assumptions
    /// - `source` is complete and never modified afterwards; the store may share its storage.
    async fn put_file(&self, key: &ObjectKey, source: &Path) -> Result<()>;

    /// Uploads a small object, such as a manifest.
    async fn put_bytes(&self, key: &ObjectKey, bytes: Bytes) -> Result<()>;

    /// Downloads an object to a new local file.
    ///
    /// # Assumptions
    /// - `destination` is never modified afterwards; it may share the store's storage.
    ///
    /// # Errors
    /// - The key is missing, or `destination` already exists.
    async fn get_file(&self, key: &ObjectKey, destination: &Path) -> Result<()>;

    /// # Errors
    /// - The key is missing.
    async fn get_bytes(&self, key: &ObjectKey) -> Result<Bytes>;

    /// Whether an object is stored at `key`.
    async fn exists(&self, key: &ObjectKey) -> Result<bool>;

    /// Every key under `prefix`, sorted. A prefix with no keys under it gives none.
    async fn list(&self, prefix: &ObjectKey) -> Result<Vec<ObjectKey>>;

    /// Deletes an object. Deleting a missing key succeeds.
    async fn delete(&self, key: &ObjectKey) -> Result<()>;
}
