//! OpenHaaS: persistent harness sessions backed by managed workspace VMs.
//!
//! A workspace is a package of execution state apart from any machine: it can stop and start on
//! demand, move between machines, and share multi-tenant machines that scale with load. Logging
//! every request makes workspaces persistent and makes sessions exportable as training data.
//!
//! - [`api`]: the HTTP API and websocket clients use, backed only by the database and file store.
//! - [`service`]: what every unit's binary shares: flags, handles and the shutdown signal.
//! - [`database`]: the shared tables the services coordinate through, on SQLite or Postgres.
//! - [`file_store`]: durable storage of immutable files, kept in a local directory.
//! - [`harness`]: the harness contract, its OpenCode and Codex implementations, and their events.
//! - [`workspace`]: the workspace service, which builds workspace VMs and runs their requests.
//! - [`vm`]: the VMs behind workspaces, with QEMU as the backend.
//! - [`tools`]: the workspace operations harnesses request.
//! - [`timing`]: the poll intervals, lease durations and timeouts the units choose.
//! - [`network`]: relay networking attached to workspace VMs.
pub mod api;
pub mod database;
pub mod file_store;
pub mod harness;
pub mod network;
pub mod service;
mod timing;
pub mod tools;
pub mod vm;
pub mod workspace;
