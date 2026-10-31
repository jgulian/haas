//! A disk as one live file and one image per save: finding what changed since the last save,
//! copying it out, and combining it into the next image.

mod workspace_disk;

use std::{path::Path, process::Output};

use serde::{Deserialize, Serialize};
use tokio::process::Command;

use super::{
    files::{FileKind, FileName, VmFiles},
    image::Image,
    qmp::{
        BlockDirtyBitmapAdd, BlockDirtyBitmapClear, BlockdevAdd, BlockdevBackup, BlockdevDel,
        BlockdevFile, Qmp, QmpCommand,
    },
};
use crate::domain::{Fault, HaasDomainFault};

/// The name of the dirty bitmap QEMU keeps on each disk.
const BITMAP: &str = "dirty";

/// A live disk file, and the dirty bitmap QEMU keeps of what changed on it since the last save.
pub(super) struct Disk {
    pub(super) role: Role,
    pub(super) live: FileName,
}

impl Disk {
    /// The OS disk, a copy of the image's, and a workspace disk of `workspace_size` bytes
    /// holding `archive`.
    pub(super) async fn create(
        image: &Image,
        archive: Option<&Path>,
        workspace_size: u64,
        files: &mut VmFiles,
    ) -> Result<[Disk; 2], Fault> {
        let os = files
            .copy(&image.disk, FileKind::LiveDisk)
            .await
            .map_err(Fault::Haas)?;

        let workspace = files.new_file(FileKind::LiveDisk);
        workspace_disk::create(
            archive,
            &files.path(&workspace),
            workspace_size,
            image.metadata.uid,
            image.metadata.gid,
        )
        .await?;

        Ok([
            Disk {
                role: Role::Os,
                live: os,
            },
            Disk {
                role: Role::Workspace,
                live: workspace,
            },
        ])
    }

    /// A reflink where the file system allows.
    pub(super) async fn from_image(
        image: &DiskImage,
        files: &mut VmFiles,
    ) -> Result<Disk, HaasDomainFault> {
        let live = files
            .copy(&files.path(&image.file), FileKind::LiveDisk)
            .await?;

        Ok(Disk {
            role: image.role,
            live,
        })
    }

    /// Starts the dirty bitmap, once QEMU runs.
    pub(super) async fn track(&self, qmp: &Qmp) -> Result<(), Fault> {
        let add = BlockDirtyBitmapAdd {
            node: self.role.id(),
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
                    node: self.role.id(),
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

        Ok(DiskImage {
            role: self.role,
            file,
        })
    }

    /// Backs up what the bitmap marks into `image`, and clears the bitmap once that's done.
    async fn back_up(&self, image: &Path, qmp: &Qmp) -> Result<(), Fault> {
        let node = format!("{}-save", self.role.id());
        let add = BlockdevAdd {
            driver: self.role.format(),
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
            device: self.role.id(),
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
            return Err(Fault::Haas(HaasDomainFault::Qemu {
                command: BlockdevBackup::NAME.into(),
                error: error.to_string(),
            }));
        }

        Ok(())
    }
}

/// Which of a VM's two disks it is.
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub(super) enum Role {
    Os,
    Workspace,
}

impl Role {
    /// QEMU's ID for the disk.
    pub(super) fn id(&self) -> &'static str {
        match self {
            Role::Os => "os",
            Role::Workspace => "workspace",
        }
    }

    /// The format of its live file: the OS disk is a copy of the image's qcow2, and the workspace
    /// disk is a raw ext4.
    pub(super) fn format(&self) -> &'static str {
        match self {
            Role::Os => "qcow2",
            Role::Workspace => "raw",
        }
    }
}

/// The disk as a save keeps it, as one file.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct DiskImage {
    role: Role,
    pub(super) file: FileName,
}

impl DiskImage {
    /// Before the pause: a copy, for the next save to back up what changed into.
    pub(super) async fn copy(&self, files: &mut VmFiles) -> Result<FileName, HaasDomainFault> {
        files
            .copy(&files.path(&self.file), FileKind::DiskImage)
            .await
    }
}

/// Runs a host tool to its end, and returns what it printed.
async fn run(command: &mut Command) -> Result<Output, HaasDomainFault> {
    let output = command
        .kill_on_drop(true)
        .output()
        .await
        .map_err(HaasDomainFault::Spawn)?;
    if !output.status.success() {
        return Err(HaasDomainFault::Tool {
            command: format!("{:?}", command.as_std()),
            stderr: String::from_utf8_lossy(&output.stderr).into(),
        });
    }

    Ok(output)
}
