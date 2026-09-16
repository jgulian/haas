use std::path::PathBuf;

use serde::{Deserialize, Serialize};

/// Writes UTF-8 text, replacing the file unless append is requested.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriteFile {
    pub path: PathBuf,
    pub content: String,
    #[serde(default)]
    pub options: WriteFileOptions,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct WriteFileOptions {
    pub append: bool,
    pub create_parents: bool,
}
