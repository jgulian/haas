//! A workspace's saves: what one holds, and which objects to upload and delete as they
//! replace each other. Paths here are `/`-separated and relative both to the workspace's
//! key prefix in the file store and to its host directory, which mirrors the store.
//! Start at [`Save`].

#[cfg(test)]
mod tests;

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use super::runner::Runner;
use crate::{file_store::ObjectKey, vm::qemu::Manifest};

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
