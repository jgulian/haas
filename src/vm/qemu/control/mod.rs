//! Clients for the channels into a running VM, one per channel.
//!
//! Each client wraps one external protocol and treats every reply as untrusted.
//! None of them track VM state; [`super::machine`] and [`super::checkpoint`] decide when they
//! may be used.
mod guest_agent;
mod qmp;
mod ssh;

pub(crate) use guest_agent::GuestAgent;
pub(crate) use qmp::Qmp;
pub(super) use qmp::qmp_request;
pub use ssh::Guest;
