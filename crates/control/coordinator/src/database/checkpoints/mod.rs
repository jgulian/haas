mod delete_unused_checkpoints;
mod listen_for_checkpoint_events;
mod listen_for_unused_checkpoints;
mod request_checkpoint;

use serde::Deserialize;

pub(crate) use delete_unused_checkpoints::delete_unused_checkpoints;
pub(crate) use listen_for_checkpoint_events::listen_for_checkpoint_events;
pub(crate) use listen_for_unused_checkpoints::listen_for_unused_checkpoints;
pub(crate) use request_checkpoint::{request_checkpoint, request_checkpoint_for_lease};

/// Tells each worker that a checkpoint may no longer be used, as a commit or a
/// restore can make the one its session ran on from, so the worker deletes it
/// ([`delete_unused_checkpoints`]).
pub(crate) const NOTIFY_UNUSED_CHECKPOINT: &str = "SELECT pg_notify('unused_checkpoint', '')";

/// What a worker is told about a session's instances. Each event carries the
/// session's barrier when it was sent, so it's for the leases taken at that
/// barrier or an earlier one.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub(crate) enum CheckpointEvent {
    Requested {
        session: i64,
        checkpoint: i64,
        /// The barrier the checkpoint raised, which every instance of the
        /// session reaches by saving.
        barrier: i64,
        file_store_base_location: String,
    },
    Revoked {
        session: i64,
        barrier: i64,
    },
    BarrierRelease {
        session: i64,
        /// The barrier every instance of the session reached.
        barrier: i64,
        frozen: bool,
        /// The checkpoint an unfrozen session runs on from, the last one it
        /// committed or was restored to. `None` if the session has none, and
        /// on a frozen release.
        checkpoint: Option<i64>,
    },
}

impl CheckpointEvent {
    pub(crate) fn session(&self) -> i64 {
        match self {
            CheckpointEvent::Requested { session, .. }
            | CheckpointEvent::Revoked { session, .. }
            | CheckpointEvent::BarrierRelease { session, .. } => *session,
        }
    }

    pub(crate) fn barrier(&self) -> i64 {
        match self {
            CheckpointEvent::Requested { barrier, .. }
            | CheckpointEvent::Revoked { barrier, .. }
            | CheckpointEvent::BarrierRelease { barrier, .. } => *barrier,
        }
    }
}

/// Where `instance`'s part of a checkpoint is in the file store, under the
/// checkpoint's `file_store_base_location`.
pub(crate) fn instance_checkpoint_root(file_store_base_location: &str, instance: i64) -> String {
    format!("{file_store_base_location}/{instance}")
}
