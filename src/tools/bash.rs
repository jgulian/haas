use std::{collections::BTreeMap, path::PathBuf, time::Duration};

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Bash {
    pub command: String,
    #[serde(default)]
    pub options: BashOptions,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct BashOptions {
    /// Defaults to /workspace. Relative directories resolve under /workspace.
    pub cwd: Option<PathBuf>,
    /// Overrides or adds guest environment variables.
    pub env: BTreeMap<String, String>,
    /// None uses the executor's default timeout.
    pub timeout: Option<Duration>,
}
