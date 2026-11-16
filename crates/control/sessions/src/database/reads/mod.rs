mod instance_config;
mod lease_state;
mod recovery_line;
mod session_metadata;

use std::time::SystemTime;

use super::checkpoints::CheckpointEvent;

pub use instance_config::instance_config;
pub use lease_state::lease_state;
pub use recovery_line::recovery_line;
pub use session_metadata::session_metadata;

pub struct LeaseState {
    pub(crate) fence: i64,
    pub taking_checkpoint: Option<CheckpointEvent>,
    pub(crate) frozen: bool,
}

pub struct RecoveryLine {
    pub(crate) checkpoint: i64,
    pub file_store_base_location: String,
    pub resume_at: SystemTime,
}
