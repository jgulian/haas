mod instance_config;
mod lease_state;
mod recovery_line;
mod session_metadata;

use std::time::SystemTime;

pub use instance_config::instance_config;
pub use lease_state::lease_state;
pub use session_metadata::session_metadata;

pub struct LeaseState {
    pub(crate) fence: i64,
    pub taking_checkpoint: Option<i64>,
    pub(crate) frozen: bool,
}

pub(crate) struct RecoveryLine {
    pub(crate) checkpoint: i64,
    pub(crate) resume_at: SystemTime,
}
