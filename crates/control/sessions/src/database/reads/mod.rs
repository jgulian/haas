mod instance_config;
mod recovery_line;

use std::time::SystemTime;

pub use instance_config::instance_config;
pub use recovery_line::recovery_line;

pub struct RecoveryLine {
    pub(crate) checkpoint: i64,
    pub file_store_base_location: String,
    pub resume_at: SystemTime,
}
