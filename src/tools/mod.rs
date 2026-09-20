//! Backend-independent tool requests. Shell commands retain their shell semantics.

mod offset;
mod parser;
mod read_file;
mod shell;
mod write_file;

pub use offset::FileOffset;
pub use parser::{AnalyzerVersion, WorkspaceOperationAnalysis, analyze};
pub use read_file::{ReadFile, ReadFileOptions};
pub use shell::{Shell, ShellOptions};
pub use write_file::{WriteFile, WriteFileOptions};

use serde::{Deserialize, Serialize};

/// An operation executed inside a workspace.
///
/// This is also the request contract used by remote workspace workers and the
/// durable workspace-operation history. Paths refer to the guest filesystem;
/// relative paths resolve under /workspace unless the operation supplies a
/// working directory.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "tool", content = "args", rename_all = "snake_case")]
pub enum WorkspaceOperation {
    Shell(Shell),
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
