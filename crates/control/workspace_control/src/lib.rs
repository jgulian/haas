//! The workspace's part of the control plane: the participant that runs a session's workspace VM.

mod manager;
mod workspace;

pub use manager::WorkspaceManager;
