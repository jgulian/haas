mod listen_for_checkpoint_events;
mod register_checkpoint;
mod request_checkpoint;

use std::time::SystemTime;

use serde::Deserialize;
use sqlx::Type;

pub use listen_for_checkpoint_events::listen_for_checkpoint_events;
pub use register_checkpoint::register_checkpoint;
pub use request_checkpoint::request_checkpoint;

#[derive(Debug, PartialEq)]
pub enum CheckpointError {
    LeaseLost,
    Abandoned,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub enum CheckpointEvent {
    Requested {
        session: i64,
        checkpoint: i64,
        frozen: bool,
        file_store_base_location: String,
    },
    Committed {
        session: i64,
        checkpoint: i64,
        frozen: bool,
        resume_at: SystemTime,
    },
    RestoreRequested {
        session: i64,
    },
}

impl CheckpointEvent {
    pub fn session(&self) -> i64 {
        match self {
            CheckpointEvent::Requested { session, .. }
            | CheckpointEvent::Committed { session, .. }
            | CheckpointEvent::RestoreRequested { session } => *session,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Type)]
#[sqlx(type_name = "checkpoint_status", rename_all = "lowercase")]
enum CheckpointStatus {
    Taking,
    Committed,
    Abandoned,
}
