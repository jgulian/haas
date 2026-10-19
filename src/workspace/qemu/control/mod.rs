//! Clients for the channels into a running VM, one per channel.
//!
//! Each client wraps one protocol and treats every reply as untrusted. None of them track VM
//! state; [`super::machine`] and [`super::checkpoint`] decide when they may be used. [`guest`]
//! runs commands on the `exec` guest channel, which [`crate::workspace::channel`] carries.
mod guest;
mod guest_agent;
mod qmp;

pub(super) use guest::EXEC;
pub(crate) use guest::quote;
pub use guest::{CommandOutput, Guest};
pub(crate) use guest_agent::GuestAgent;
pub(crate) use qmp::Qmp;
pub(super) use qmp::qmp_request;
