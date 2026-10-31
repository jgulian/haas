//! What each part of a VM adds: its devices, its guest programs, its saved state, and the requests
//! it answers. While answering one, a capability can ask claim to boot the VM, or report that the
//! guest faulted. Whatever no capability owns is the VM's base. It decides what the VM is given, so
//! it owns the workspace's complete mediation, and each capability says which guarantees it gives
//! up.
//!
//! Note: Core has one capability, guest_tools. The rest are handed to the workspace service when it
//! starts, so workspace never depends on harness.

use crate::coordinator::messages::{Messages, Request};

/// Every capability a workspace has, by the names requests use.
pub(super) trait Capabilities {
    /// Handles a request, and sends its answer to `messages`.
    async fn handle(&self, request: Request, messages: &impl Messages) -> Handled;

    /// Runs the setup script as root, in the working directory, through guest_tools.
    async fn setup(&self, script: &str) -> Setup;
}

/// What came of a request.
#[derive(Debug, PartialEq)]
pub(super) enum Handled {
    Answered,
    /// It needs the guest, and the VM is offline.
    Boot,
    GuestFaulted,
}

/// How the setup script went.
pub(super) enum Setup {
    Succeeded,
    Failed,
}
