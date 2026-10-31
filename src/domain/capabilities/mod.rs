//! What a guest offers the host. Guest tools is in every VM, and it's the one capability that uses
//! the guest's shell.
//!
//! Diagrams, in `diagrams/`: a guest tools request.

mod guest_tools;

pub(super) use self::guest_tools::{GuestTools, GuestToolsSave};
