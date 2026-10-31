//! How the API, workspaces and agents coordinate, through the database and over direct channels:
//! which workers are registered, who holds each workspace and agent, the messages between them,
//! the signal each commit sends, the coordinated checkpoint, and the workspace clock. The API, the
//! workspace service and the harness reach those tables and channels only through it.
//!
//! Note: Every service uses it the same way. How each fits it into its own loop is left to that
//! service.

pub(crate) mod checkpoint;
pub(crate) mod leasing;
pub(crate) mod messages;
mod registry;
pub(crate) mod transport;
pub(crate) mod workspace;
