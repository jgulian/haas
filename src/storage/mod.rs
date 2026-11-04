//! Where and how HaaS keeps what has to survive a failure. It's what the stable storage assumption
//! is about.

pub(crate) mod database;
pub(crate) mod file_store;
