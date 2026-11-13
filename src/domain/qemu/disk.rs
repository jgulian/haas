//! A disk as one live file and one image per save: finding what changed since the last save,
//! copying it out, and combining it into the next image.

use std::path::{Path, PathBuf};

use super::image::Image;
use crate::domain::{
    Fault,
    disk::{Drive, copy_file},
};

pub(super) const NODE: &str = "disk";

pub(super) const FORMAT: &str = "raw";

/// A live disk file.
pub(super) struct Disk {
    pub(super) live: PathBuf,
    pub(super) drive: Drive,
}

impl Disk {
    /// A copy of the image's disk, grown by `workspace_size` bytes, holding `archive` at
    /// /workspace.
    pub(super) async fn create(
        image: &Image,
        archive: Option<&Path>,
        workspace_size: u64,
        directory: &Path,
    ) -> Result<Disk, Fault> {
        let live = directory.join("disk");
        let drive = Drive::new(live.clone());
        let filling = drive.clone();
        let image_disk = image.disk.clone();
        let live_disk = live.clone();
        let archive = archive.map(Path::to_path_buf);
        let uid = image.metadata.uid;
        let gid = image.metadata.gid;
        tokio::task::spawn_blocking(move || {
            copy_file(&image_disk, &live_disk)?;
            filling.grow(workspace_size)?;
            filling.add_workspace(archive.as_deref(), uid, gid)
        })
        .await
        .expect("Filling a disk doesn't panic")?;

        Ok(Disk { live, drive })
    }
}
