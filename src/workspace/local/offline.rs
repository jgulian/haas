use std::{
    collections::{HashMap, VecDeque},
    path::{Component, Path, PathBuf},
};

use anyhow::{Context, Result, bail};

use crate::{
    tools::{ReadFile, ToolOutput, WriteFile},
    workspace::{GUEST_WORKSPACE, OfflineDisk, OfflineFile, Vm, layout::SlotFiles},
};

/// Whether `path` resolves inside the workspace filesystem, the only one readable offline.
pub(super) fn in_workspace(path: &Path) -> bool {
    guest_path(path).starts_with(GUEST_WORKSPACE)
}

/// A write accepted while hibernated, with its tool-call number.
pub(super) struct PendingWrite {
    path: PathBuf,
    pub(super) write: WriteFile,
    pub(super) record: u64,
}

/// File access to the committed checkpoint, caching its unmodified contents for one hibernation.
pub(super) struct OfflineCheckpoint<V: Vm> {
    slot: SlotFiles,
    generation: u64,
    disk: Option<V::OfflineDisk>,
    files: HashMap<PathBuf, OfflineFile>,
}

impl<V: Vm> OfflineCheckpoint<V> {
    pub(super) fn new(slot: SlotFiles, generation: u64) -> Self {
        Self {
            slot,
            generation,
            disk: None,
            files: HashMap::new(),
        }
    }

    pub(super) async fn read(
        &mut self,
        read: &ReadFile,
        pending: &VecDeque<PendingWrite>,
    ) -> Result<ToolOutput> {
        let path = guest_path(&read.path);
        let content = match self.file(&path, pending).await? {
            OfflineFile::Regular(content) => content,
            OfflineFile::Directory => bail!("{}: Is a directory", path.display()),
            OfflineFile::Missing => bail!("{}: No such file or directory", path.display()),
        };

        Ok(ToolOutput {
            output: String::from_utf8_lossy(&read.select(&content)?).into_owned(),
            exit_code: Some(0),
        })
    }

    /// Checks what the write would find in the guest, then buffers it for replay.
    pub(super) async fn write(
        &mut self,
        write: WriteFile,
        record: u64,
        pending: &mut VecDeque<PendingWrite>,
    ) -> Result<ToolOutput> {
        let path = guest_path(&write.path);
        if self.file(&path, pending).await? == OfflineFile::Directory {
            bail!("{}: Is a directory", path.display());
        }

        let parent = path.parent().context("File path has no parent")?;
        for ancestor in parent.ancestors() {
            match self.file(ancestor, pending).await? {
                OfflineFile::Directory => break,
                OfflineFile::Regular(_) => bail!("{}: Not a directory", ancestor.display()),
                OfflineFile::Missing if write.options.create_parents => {}
                OfflineFile::Missing => {
                    bail!("{}: No such file or directory", ancestor.display())
                }
            }
        }
        pending.push_back(PendingWrite {
            path,
            write,
            record,
        });

        Ok(ToolOutput {
            output: String::new(),
            exit_code: Some(0),
        })
    }

    /// The checkpoint's file with buffered writes applied.
    async fn file(&mut self, path: &Path, pending: &VecDeque<PendingWrite>) -> Result<OfflineFile> {
        let base = match self.files.get(path) {
            Some(file) => file.clone(),
            None => {
                let disk = match self.disk.take() {
                    Some(disk) => disk,
                    None => {
                        self.slot.verify_generation(self.generation).await?;
                        V::open_offline_disk(&self.slot)
                            .await
                            .context("Open offline checkpoint disk")?
                    }
                };
                let relative = path
                    .strip_prefix(GUEST_WORKSPACE)
                    .with_context(|| format!("Offline path is outside {GUEST_WORKSPACE}"))?;
                let file = self
                    .disk
                    .insert(disk)
                    .read_file(&Path::new("/").join(relative))
                    .await?;
                self.files.insert(path.to_path_buf(), file.clone());
                file
            }
        };

        Ok(apply(base, path, pending))
    }
}

/// Resolves a tool path like the guest shell does, but lexically: offline `..` does not
/// follow symlinks or require the preceding component to exist.
pub(super) fn guest_path(path: &Path) -> PathBuf {
    let mut resolved = PathBuf::from("/");
    for component in Path::new(GUEST_WORKSPACE).join(path).components() {
        match component {
            Component::Normal(name) => resolved.push(name),
            Component::ParentDir => {
                resolved.pop();
            }
            Component::RootDir | Component::CurDir | Component::Prefix(_) => {}
        }
    }

    resolved
}

/// Replays buffered writes, in order, onto the checkpoint's version of `path`.
fn apply<'a>(
    mut file: OfflineFile,
    path: &Path,
    pending: impl IntoIterator<Item = &'a PendingWrite>,
) -> OfflineFile {
    for pending in pending {
        let options = &pending.write.options;
        if pending.path == path {
            let existing = match file {
                OfflineFile::Regular(existing) => Some(existing),
                OfflineFile::Directory | OfflineFile::Missing => None,
            };
            file = OfflineFile::Regular(pending.write.apply(existing));
        } else if options.create_parents
            && file == OfflineFile::Missing
            && pending.path.starts_with(path)
        {
            file = OfflineFile::Directory;
        }
    }

    file
}

#[cfg(test)]
#[path = "../../../tests/autogen/workspace_offline.rs"]
mod tests;
