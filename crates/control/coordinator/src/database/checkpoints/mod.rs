mod listen_for_checkpoint_events;
mod request_checkpoint;

use serde::Deserialize;

pub(crate) use listen_for_checkpoint_events::listen_for_checkpoint_events;
pub(crate) use request_checkpoint::{request_checkpoint, request_checkpoint_for_lease};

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
    },
    BarrierRelease {
        session: i64,
        frozen: bool,
        resume_at_micros: Option<i64>,
        /// The session's latest committed checkpoint, which an unfrozen session
        /// runs on from. `None` if the session has none, and on a
        /// frozen release.
        checkpoint: Option<i64>,
    },
}

impl CheckpointEvent {
    pub(crate) fn session(&self) -> i64 {
        match self {
            CheckpointEvent::Requested { session, .. }
            | CheckpointEvent::Revoked { session }
            | CheckpointEvent::BarrierRelease { session, .. } => *session,
        }
    }
}

/// Where `instance`'s part of a checkpoint is in the file store, under the
/// checkpoint's `file_store_base_location`.
pub(crate) fn instance_checkpoint_root(file_store_base_location: &str, instance: i64) -> String {
    format!("{file_store_base_location}/{instance}")
}
