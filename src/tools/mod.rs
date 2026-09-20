//! Backend-independent tool requests. Shell commands retain their shell semantics.

pub mod bash;
pub mod offset;
pub mod read_file;
pub mod shell;
pub mod sub_agent;
pub mod write_file;

pub use bash::Bash;
pub use offset::FileOffset;
pub use read_file::ReadFile;
pub use sub_agent::SubAgent;
pub use write_file::WriteFile;

use serde::{Deserialize, Serialize};

/// Structured operations a workspace can execute or inspect before execution.
/// Paths refer to the guest filesystem; relative paths resolve under /workspace
/// unless the tool supplies a working directory.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "tool", content = "args", rename_all = "snake_case")]
pub enum ToolCall {
    Noop,
    Bash(Bash),
    SubAgent(SubAgent),
    ReadFile(ReadFile),
    WriteFile(WriteFile),
}

/// Displayable tool output. Execution failures use the workspace's Result;
/// a completed shell command may return a nonzero exit code here.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolOutput {
    pub output: String,
    pub exit_code: Option<i32>,
}
