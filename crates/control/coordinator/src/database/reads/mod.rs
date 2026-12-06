mod instance_config;
mod recovery_line;

use std::time::SystemTime;

pub(crate) use instance_config::instance_config;
pub(crate) use recovery_line::recovery_line;

pub(crate) struct RecoveryLine {
    pub(crate) checkpoint: i64,
    pub file_store_base_location: String,
    pub resume_at: SystemTime,
}
