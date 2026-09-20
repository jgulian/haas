//! Backend-independent tool requests. Shell commands retain their shell semantics.

mod bash;
mod offset;
mod read_file;
#[cfg(test)]
mod shell;
mod sub_agent;
mod write_file;

pub use bash::{Bash, BashOptions};
pub use offset::FileOffset;
pub use read_file::{ReadFile, ReadFileOptions};
pub use sub_agent::SubAgent;
pub use write_file::{WriteFile, WriteFileOptions};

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
