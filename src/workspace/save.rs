//! What one of a workspace's saves holds, and which objects to upload and delete as saves replace
//! each other.

use crate::coordinator::checkpoint::CheckpointId;

/// A workspace's saves in the file store. HaaS parts are fail-stop, so a failing store panics.
pub(super) trait Saves<S> {
    /// Uploads the files of `save` the file store doesn't hold yet, under `checkpoint`.
    async fn upload(&self, save: &S, checkpoint: CheckpointId);

    /// Downloads the files of `save` this host doesn't hold yet.
    async fn fetch(&self, save: &S);

    /// Deletes what checkpoints up to and including `checkpoint` uploaded.
    async fn delete_up_to(&self, checkpoint: CheckpointId);
}
