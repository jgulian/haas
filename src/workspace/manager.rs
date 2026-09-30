use std::path::PathBuf;

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug)]
pub struct WorkspaceData {
    /// Host tar.gz path, extracted by the guest tar command as the SSH user.
    pub archive: PathBuf,
}

/// Model-visible workspace environment; date follows the current host UTC clock.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceMetadata {
    pub directory: String,
    pub worktree: String,
    pub is_git_repo: bool,
    pub platform: String,
    pub date: String,
}
