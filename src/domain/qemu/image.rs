//! Reading an image in our format: what a VM boots from.

use std::{
    io,
    path::{Path, PathBuf},
};

use serde::Deserialize;

use crate::domain::HaasDomainFault;

/// An image in our format, which another layer builds and caches.
pub(super) struct Image {
    /// The OS disk.
    pub(super) disk: PathBuf,
    /// The cloud-init seed.
    pub(super) seed: PathBuf,
    pub(super) metadata: ImageMetadata,
}

impl Image {
    /// Reads the metadata beside the disk.
    pub(super) async fn open(directory: &Path) -> Result<Image, HaasDomainFault> {
        let path = directory.join("metadata.json");
        let failed = |error| HaasDomainFault::Files {
            path: path.clone(),
            error,
        };
        let metadata = tokio::fs::read(&path).await.map_err(failed)?;
        let metadata =
            serde_json::from_slice(&metadata).map_err(|error| failed(io::Error::other(error)))?;

        Ok(Image {
            disk: directory.join("base.qcow2"),
            seed: directory.join("seed.img"),
            metadata,
        })
    }
}

/// What an image says about its guest.
#[derive(Deserialize)]
pub(super) struct ImageMetadata {
    /// The guest's OS, as harnesses are told it.
    pub(super) platform: String,
    /// The command that runs another as root, without a password.
    root: String,
    /// The guest user, who owns the workspace's files.
    pub(super) uid: u32,
    pub(super) gid: u32,
}
