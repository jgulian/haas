//! The tool contract: what a harness sends when it needs someone outside the harness, and the
//! answers it gets back. `workspace` goes to the workspace and `client` to the client.
//! `tests/fixtures/tools.json` pins the JSON.

mod client;
#[cfg(test)]
mod tests;
mod workspace;

pub use client::ToolCall;
pub use workspace::{
    AfterExit, CommandResult, CommandTime, FileError, OperationRequest, ShellRequest,
    WorkspaceMetadata, WorkspaceRequest, WorkspaceResult, WorkspaceTool, WriteStdinRequest,
};
