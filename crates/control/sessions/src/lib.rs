//! The records, and the transactions that read and write them. It owns the one lease fence, which
//! every fenced write checks. Messages between participants don't pass through it.

pub mod config;
mod database;
mod router;

pub use database::{barriers, checkpoints, create_tables, leases, reads, workers};
pub use router::router;
