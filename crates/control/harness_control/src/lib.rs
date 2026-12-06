//! The harness's part of the control plane: the API's routes to a session's agent, the participant
//! that runs the agent, and what the agent needs in its session's workspace.

mod configure_workspace;
mod harness;
mod manager;

pub use configure_workspace::configure_workspace;
pub use manager::HarnessManager;
