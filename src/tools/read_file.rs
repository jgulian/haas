use std::path::PathBuf;

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadFile {
    pub path: PathBuf,
    #[serde(default)]
    pub options: ReadFileOptions,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ReadFileOptions {
    /// Zero-based number of lines to skip.
    pub offset: usize,
    /// Maximum lines returned; None reads to the end.
    pub limit: Option<usize>,
}
