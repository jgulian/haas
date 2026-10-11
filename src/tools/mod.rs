//! The tool contract: what a harness sends when it needs someone outside the harness, and the
//! answers it gets back. `workspace` goes to the workspace, `agents` to the harness manager, and
//! `client` to the client. `tests/fixtures/tools.json` pins the JSON.

mod agents;
mod client;
#[cfg(test)]
mod tests;
mod workspace;

pub use agents::{
    AgentInput, AgentRequest, AgentResponse, AgentSpawn, AgentState, AgentStatus, Fork,
};
pub use client::ToolCall;
pub use workspace::{
    AfterExit, CommandResult, CommandTime, FileError, ShellRequest, WorkspaceMetadata,
    WorkspaceRequest, WorkspaceResult, WorkspaceTool, WriteStdinRequest,
};
