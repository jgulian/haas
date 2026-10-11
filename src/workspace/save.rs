//! A workspace's saves: what one holds, which objects to upload and delete as they replace
//! each other, and moving them between the file store and the host. Paths here are
//! `/`-separated and relative both to the workspace's key prefix in the file store and to its
//! host directory, which mirrors the store. Start at [`Save`], then [`Saves`].

#[cfg(test)]
mod tests;

use std::{
    collections::BTreeSet,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result};
use bytes::Bytes;
use serde::{Deserialize, Serialize};

use super::{remove_directory, runner::Runner};
use crate::{
    database::WorkspaceId,
    file_store::{FileStore, ObjectKey},
    vm::{Usage, qemu::Manifest},
};

const MEMORY: &str = "memory.bin";

const MANIFEST: &str = "manifest.json";

/// One save of a workspace's VM, stored as its `manifest.json`, which `checkpoint_pointer`
/// names. The VM manifest lists the disk and image files; the memory image sits beside the
/// manifest. The runner's sessions travel with the save, so a restored VM's command sessions
/// keep returning output from where their last answered request stopped.
#[derive(Serialize, Deserialize)]
pub(super) struct Save {
    /// `saves/<token>-<generation>`: unique to one save, since the token is unique to the
    /// holder's claim and the generation counts its saves.
    pub(super) directory: String,
    pub(super) vm: Manifest,
    pub(super) sessions: Runner,
    /// What the VM used on the host up to this save, across all its earlier restores.
    pub(super) usage: Usage,
}

impl Save {
    pub(super) fn directory(token: i64, generation: u64) -> String {
        format!("saves/{token}-{generation}")
    }

    /// The memory image of the save in `directory`.
    pub(super) fn memory_in(directory: &str) -> String {
        format!("{directory}/{MEMORY}")
    }

    pub(super) fn memory(&self) -> String {
        Self::memory_in(&self.directory)
    }

    pub(super) fn manifest(&self) -> String {
        format!("{}/{MANIFEST}", self.directory)
    }

    /// Every file the save needs on the host to restore: the VM's files and the memory image.
    pub(super) fn files(&self) -> impl Iterator<Item = String> + '_ {
        self.vm.files().chain([self.memory()])
    }

    /// Every object of the save, its manifest included.
    fn objects(&self) -> BTreeSet<String> {
        self.files().chain([self.manifest()]).collect()
    }

    /// The files to upload for this save when `previous` is already stored: objects are
    /// immutable, so a file both saves list is never uploaded again.
    pub(super) fn uploads(&self, previous: Option<&Self>) -> Vec<String> {
        let stored = previous.map(Self::objects).unwrap_or_default();

        self.files().filter(|file| !stored.contains(file)).collect()
    }

    /// The objects of `previous` this save doesn't use, to delete once this save is committed.
    pub(super) fn replaces(&self, previous: &Self) -> Vec<String> {
        previous
            .objects()
            .difference(&self.objects())
            .cloned()
            .collect()
    }

    /// The `listed` keys under the `prefix` directory that `latest` doesn't use: everything
    /// but the latest save, or every such key when there is none. A key that merely starts
    /// with `prefix`, such as `workspaces/10/...` for `workspaces/1`, is never chosen.
    pub(super) fn unreferenced<'a>(
        latest: Option<&Self>,
        prefix: &str,
        listed: &'a [ObjectKey],
    ) -> Vec<&'a ObjectKey> {
        let kept = latest.map(Self::objects).unwrap_or_default();

        listed
            .iter()
            .filter(|key| {
                let relative = key
                    .as_str()
                    .strip_prefix(prefix)
                    .and_then(|key| key.strip_prefix('/'));
                relative.is_some_and(|relative| !kept.contains(relative))
            })
            .collect()
    }
}

/// Where one workspace's saves live: its key prefix in the file store, and the host directory
/// mirroring it. Each operation that moves them takes the file store it moves them through.
pub(super) struct Saves {
    prefix: String,
    directory: PathBuf,
}

impl Saves {
    pub(super) fn new(workspace: WorkspaceId, directory: PathBuf) -> Self {
        Self {
            prefix: format!("workspaces/{}", workspace.0),
            directory,
        }
    }

    pub(super) fn directory(&self) -> &Path {
        &self.directory
    }

    pub(super) fn key(&self, relative: &str) -> Result<ObjectKey> {
        ObjectKey::new(format!("{}/{relative}", self.prefix))
    }

    pub(super) fn local(&self, relative: &str) -> PathBuf {
        self.directory.join(relative)
    }

    /// Reads the save `pointer` names.
    ///
    /// # Errors
    /// - The file store fails, or the manifest isn't a save.
    pub(super) async fn fetch(&self, store: &dyn FileStore, pointer: &str) -> Result<Save> {
        let bytes = store.get_bytes(&ObjectKey::new(pointer)?).await?;

        serde_json::from_slice(&bytes).context("Read the workspace's save manifest")
    }

    /// Downloads the files of `save` the host directory lacks.
    ///
    /// # Errors
    /// - The file store or the host file system fails.
    pub(super) async fn download(&self, store: &dyn FileStore, save: &Save) -> Result<()> {
        for file in save.files() {
            let local = self.local(&file);
            if tokio::fs::try_exists(&local).await? {
                continue;
            }

            let parent = local
                .parent()
                .context("A save's files sit in directories")?;
            tokio::fs::create_dir_all(parent).await?;
            store.get_file(&self.key(&file)?, &local).await?;
        }

        Ok(())
    }

    /// Uploads `save`'s files that `previous` didn't already store, then its manifest.
    ///
    /// # Errors
    /// - The file store fails; the save isn't committed, so its uploads are only garbage.
    pub(super) async fn upload(
        &self,
        store: &dyn FileStore,
        save: &Save,
        previous: Option<&Save>,
    ) -> Result<()> {
        for file in save.uploads(previous) {
            store
                .put_file(&self.key(&file)?, &self.local(&file))
                .await?;
        }

        store
            .put_bytes(
                &self.key(&save.manifest())?,
                Bytes::from(serde_json::to_vec(save)?),
            )
            .await
    }

    /// Deletes the objects of `previous` that the newly committed `latest` doesn't use, and
    /// its memory image on this host. Disk files the VM no longer uses are removed by its
    /// next save.
    pub(super) async fn delete_replaced(
        &self,
        store: &dyn FileStore,
        previous: &Save,
        latest: &Save,
    ) -> Result<()> {
        for object in latest.replaces(previous) {
            store.delete(&self.key(&object)?).await?;
        }

        remove_directory(&self.local(&previous.directory)).await
    }

    /// Deletes every object of the workspace the `latest` save doesn't use, including any an
    /// earlier holder uploaded but never committed.
    pub(super) async fn delete_unreferenced(
        &self,
        store: &dyn FileStore,
        latest: Option<&Save>,
    ) -> Result<()> {
        let listed = store.list(&ObjectKey::new(self.prefix.as_str())?).await?;
        for key in Save::unreferenced(latest, &self.prefix, &listed) {
            store.delete(key).await?;
        }

        Ok(())
    }
}
