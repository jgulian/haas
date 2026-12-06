mod listen_for_checkpoint_events;
mod register_checkpoint;
mod request_checkpoint;

use serde::Deserialize;
use sqlx::Type;

pub(crate) use listen_for_checkpoint_events::listen_for_checkpoint_events;
pub(crate) use register_checkpoint::register_checkpoint;
pub(crate) use request_checkpoint::request_checkpoint;

#[derive(Debug, PartialEq)]
pub(crate) enum CheckpointError {
    LeaseLost,
    Abandoned,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub(crate) enum CheckpointEvent {
    Requested {
        session: i64,
        checkpoint: i64,
        frozen: bool,
        file_store_base_location: String,
    },
    RestoreRequested {
        session: i64,
    },
    BarrierRelease {
        session: i64,
    },
}

impl CheckpointEvent {
    pub(crate) fn session(&self) -> i64 {
        match self {
            CheckpointEvent::Requested { session, .. }
            | CheckpointEvent::RestoreRequested { session }
            | CheckpointEvent::BarrierRelease { session } => *session,
        }
    }
}

/// Where `instance`'s part of a checkpoint is in the file store, under the checkpoint's
/// `file_store_base_location`.
pub(crate) fn instance_checkpoint_root(file_store_base_location: &str, instance: i64) -> String {
    format!("{file_store_base_location}/{instance}")
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Type)]
#[sqlx(type_name = "checkpoint_status", rename_all = "lowercase")]
enum CheckpointStatus {
    Taking,
    Committed,
    Abandoned,
}
