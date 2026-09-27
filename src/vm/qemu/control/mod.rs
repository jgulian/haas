//! Clients for the channels into a running VM, one per channel.
mod guest_agent;
mod qmp;
mod ssh;

pub(super) use guest_agent::GuestAgent;
pub(super) use qmp::{Qmp, qmp_request};
pub(super) use ssh::Ssh;
