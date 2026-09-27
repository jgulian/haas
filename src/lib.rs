//! OpenHaaS: persistent harness sessions backed by managed workspace VMs.
//!
//! - [`session`]: the HTTP API and manager that create sessions and run turns.
//! - [`harness`]: coding-agent harnesses such as OpenCode, and their event streams.
//! - [`database`]: the SQLite store for sessions, threads, events and workspaces.
//! - [`workspace`]: workspace managers, residency policy and offline file access.
//! - [`vm`]: the VMs behind workspaces, with QEMU as the backend.
//! - [`tools`]: the workspace operations harnesses request.
//! - [`network`]: relay networking attached to workspace VMs.
//!
//! # Properties
//! These end-to-end tests run real OpenCode, the HTTP tool router and QEMU, with only
//! the model mocked. Run them with `python3 scripts/check.py --qemu`.
//! - A session's tool calls run in its workspace VM, and every event is committed
//!   before it is streamed and remains readable after teardown.
//!   ([`tests/end_to_end.rs::one_session_executes_tools_and_persists_events`](https://github.com/jgulian/haas/blob/main/tests/end_to_end.rs))
//! - A subagent works in its parent's workspace without seeing the parent's private
//!   context, and its result returns to the parent.
//!   ([`tests/subagent.rs::child_uses_shared_workspace_and_returns_to_parent`](https://github.com/jgulian/haas/blob/main/tests/subagent.rs))
pub mod database;
pub mod harness;
pub mod network;
pub mod session;
pub mod tools;
pub mod vm;
pub mod workspace;
