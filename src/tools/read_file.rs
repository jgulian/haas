use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use super::FileOffset;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadFile {
    pub path: PathBuf,
    #[serde(default)]
    pub options: ReadFileOptions,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ReadFileOptions {
    /// Starting position in lines. Selection always proceeds toward EOF.
    pub offset: FileOffset,
    /// Maximum lines returned; None reads to the end.
    pub limit: Option<usize>,
}
