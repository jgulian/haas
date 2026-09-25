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

impl WriteFile {
    pub(crate) fn apply(&self, existing: Option<Vec<u8>>) -> Vec<u8> {
        match existing {
            Some(mut existing) if self.options.append => {
                existing.extend_from_slice(self.content.as_bytes());
                existing
            }
            _ => self.content.as_bytes().to_vec(),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct WriteFileOptions {
    pub append: bool,
    pub create_parents: bool,
}
