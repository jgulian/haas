mod instance_config;
mod other_instances;
mod recovery_line;

use std::time::SystemTime;

pub(crate) use instance_config::instance_config;
pub(crate) use other_instances::other_instances;
pub(crate) use recovery_line::recovery_line;

pub(crate) struct RecoveryLine {
    pub(crate) checkpoint: i64,
    pub(crate) file_store_base_location: String,
    pub(crate) resume_at: SystemTime,
}
