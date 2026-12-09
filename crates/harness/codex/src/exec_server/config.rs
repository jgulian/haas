use rmpv::Value;
use serde::{Deserialize, Serialize};

use super::WorkspaceArchive;

/// Configuration for [`super::ExecServer`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecServerConfig {
    /// The archive unpacked into the workspace when the VM first boots, if
    /// there is one.
    pub workspace_archive: Option<WorkspaceArchive>,
}

/// The archive as binary, or nil without one.
impl From<ExecServerConfig> for Value {
    fn from(config: ExecServerConfig) -> Value {
        match config.workspace_archive {
            Some(WorkspaceArchive(archive)) => Value::Binary(archive),
            None => Value::Nil,
        }
    }
}

impl From<Value> for ExecServerConfig {
    fn from(value: Value) -> ExecServerConfig {
        let workspace_archive = match value {
            Value::Binary(archive) => Some(WorkspaceArchive(archive)),
            Value::Nil => None,
            value => panic!("An ExecServer state is an archive or nil: {value:?}"),
        };

        ExecServerConfig { workspace_archive }
    }
}
