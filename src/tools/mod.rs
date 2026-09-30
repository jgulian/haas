//! The tool contract: what a harness sends when a native tool needs someone outside the harness,
//! and the answers it gets back. `workspace` goes to the workspace, `agents` to the harness
//! manager, and `client` to the client. `tests/fixtures/tools.json` pins the JSON.

mod agents;
mod client;
#[cfg(test)]
mod tests;
mod workspace;

pub use agents::{
    AgentInput, AgentRequest, AgentResponse, AgentSpawn, AgentState, AgentStatus, Fork,
};
pub use client::{Ask, AskAnswer, AskOption, AskQuestion};
pub use workspace::{
    CommandResult, ShellRequest, WorkspaceRequest, WorkspaceResult, WriteStdinRequest,
};
