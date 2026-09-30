//! OpenHaaS: persistent harness sessions backed by managed workspace VMs.
//!
//! - [`database`]: the shared tables the services coordinate through, on SQLite or Postgres.
//! - [`file_store`]: durable storage of immutable files, kept in a local directory.
//! - [`harness`]: coding-agent harnesses such as OpenCode, and their events.
//! - [`workspace`]: a workspace VM and the operations run inside it.
//! - [`vm`]: the VMs behind workspaces, with QEMU as the backend.
//! - [`tools`]: the workspace operations harnesses request.
//! - [`network`]: relay networking attached to workspace VMs.
pub mod database;
pub mod file_store;
pub mod harness;
pub mod network;
pub mod tools;
pub mod vm;
pub mod workspace;
