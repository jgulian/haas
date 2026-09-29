//! Sessions: a workspace plus its harness threads, and the public HTTP API over them.
//!
//! [`SessionManager`] owns the lifecycle and pending client tool calls; `api` translates
//! it to HTTP, and `config` holds what a client fixes at session start. Start at `manager`.
mod api;
mod client_tools;
mod config;
mod events;
mod manager;

pub use api::{SessionCreated, router};
pub use client_tools::{ClientToolResult, PendingClientTool};
pub use config::{ClientTool, Consistency, SessionConfig};
pub use manager::{CreatedSession, SessionError, SessionManager};
