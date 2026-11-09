//! A disk as one live file and one image per save: finding what changed since the last save,
//! copying it out, and combining it into the next image.

mod debugfs;
mod drive;

use std::{
    path::Path,
    process::{Command, Output},
};

use serde::{Deserialize, Serialize};

use self::drive::Drive;
use super::{
    files::{FileKind, FileName, VmFiles},
    image::Image,
    qmp::{
        BlockDirtyBitmapAdd, BlockDirtyBitmapClear, BlockdevAdd, BlockdevBackup, BlockdevDel,
        BlockdevFile, Qmp, QmpCommand,
    },
};
use crate::domain::{DomainFault, Fault};

/// The name of the dirty bitmap QEMU keeps on each disk.
const BITMAP: &str = "dirty";

pub(super) const NODE: &str = "disk";

pub(super) const FORMAT: &str = "raw";

/// A live disk file, and the dirty bitmap QEMU keeps of what changed on it since the last save.
pub(super) struct Disk {
    pub(super) live: FileName,
}

impl Disk {
    /// A copy of the image's disk, grown by `workspace_size` bytes, holding `archive` at
    /// /workspace.
    pub(super) async fn create(
        image: &Image,
        archive: Option<&Path>,
        workspace_size: u64,
        files: &mut VmFiles,
    ) -> Result<Disk, Fault> {
        let live = files
            .copy(&image.disk, FileKind::LiveDisk)
            .await
            .map_err(Fault::Haas)?;
        let drive = Drive::new(files.path(&live));
        let archive = archive.map(Path::to_path_buf);
        let uid = image.metadata.uid;
        let gid = image.metadata.gid;
        tokio::task::spawn_blocking(move || {
            drive.grow(workspace_size).map_err(Fault::Haas)?;
            drive.add_workspace(archive.as_deref(), uid, gid)
        })
        .await
        .expect("Filling a disk doesn't panic")?;

        Ok(Disk { live })
    }

    /// A reflink where the file system allows.
    pub(super) async fn from_image(
        image: &DiskImage,
        files: &mut VmFiles,
    ) -> Result<Disk, DomainFault> {
        let live = files
            .copy(&files.path(&image.file), FileKind::LiveDisk)
            .await?;

        Ok(Disk { live })
    }

    /// Starts the dirty bitmap, once QEMU runs.
    pub(super) async fn track(&self, qmp: &Qmp) -> Result<(), Fault> {
        let add = BlockDirtyBitmapAdd {
            node: NODE,
            name: BITMAP,
        };
        qmp.execute(add).await?;

        Ok(())
    }

    /// With the guest's CPUs stopped, this save's image. The first save copies the live file.
    /// A later one backs up what the bitmap marks into `copy`, the last save's image copied.
    pub(super) async fn save(
        &self,
        copy: Option<FileName>,
        qmp: &Qmp,
        files: &mut VmFiles,
    ) -> Result<DiskImage, Fault> {
        let file = match copy {
            None => {
                let file = files
                    .copy(&files.path(&self.live), FileKind::DiskImage)
                    .await
                    .map_err(Fault::Haas)?;
                let clear = BlockDirtyBitmapClear {
                    node: NODE,
                    name: BITMAP,
                };
                qmp.execute(clear).await?;
                file
            }
            Some(file) => {
                self.back_up(&files.path(&file), qmp).await?;
                file
            }
        };

        Ok(DiskImage { file })
    }

    /// Backs up what the bitmap marks into `image`, and clears the bitmap once that's done.
    async fn back_up(&self, image: &Path, qmp: &Qmp) -> Result<(), Fault> {
        let node = format!("{NODE}-save");
        let add = BlockdevAdd {
            driver: FORMAT,
            node_name: &node,
            file: BlockdevFile {
                driver: "file",
                filename: image.to_path_buf(),
            },
        };
        qmp.execute(add).await?;

        let mut events = qmp.subscribe();
        let backup = BlockdevBackup {
            job_id: &node,
            device: NODE,
            target: &node,
            sync: "bitmap",
            bitmap: BITMAP,
            bitmap_mode: "on-success",
        };
        qmp.execute(backup).await?;
        let completed = events
            .until(|event| {
                event.event == "BLOCK_JOB_COMPLETED" && event.data["device"] == node.as_str()
            })
            .await?;
        qmp.execute(BlockdevDel { node_name: &node }).await?;
        if let Some(error) = completed.data.get("error") {
            return Err(Fault::Haas(DomainFault(format!(
                "QMP {}: The backup failed: {error}",
                BlockdevBackup::NAME
            ))));
        }

        Ok(())
    }
}

/// The disk as a save keeps it, as one file.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct DiskImage {
    pub(super) file: FileName,
}

impl DiskImage {
    /// Before the pause: a copy, for the next save to back up what changed into.
    pub(super) async fn copy(&self, files: &mut VmFiles) -> Result<FileName, DomainFault> {
        files
            .copy(&files.path(&self.file), FileKind::DiskImage)
            .await
    }
}

/// Runs a host tool to its end, and returns what it printed.
fn run(command: &mut Command) -> Result<Output, DomainFault> {
    let output = command
        .output()
        .map_err(|error| DomainFault(format!("{command:?}: Spawning failed: {error}")))?;
    if !output.status.success() {
        return Err(DomainFault(format!(
            "{command:?}: The command failed: {}",
            String::from_utf8_lossy(&output.stderr)
        )));
    }

    Ok(output)
}
