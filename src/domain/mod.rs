//! How a VM is run, checkpointed and restored: QEMU's for workspaces, and Firecracker's for
//! harnesses.

mod capabilities;
mod channel;
mod firecracker;
mod http_relay;
mod qemu;
mod shell;

use std::{io, os::fd::OwnedFd, path::PathBuf, time::Duration};

use tokio::net::UnixStream;

pub(crate) use self::{
    capabilities::GuestTools,
    channel::{ChannelEnd, ChannelName},
    qemu::{QemuVm, SaveManifest},
};

/// One of the two failures. Bugs still panic.
#[derive(Debug)]
pub(crate) enum Fault {
    Haas(HaasDomainFault),
    Guest(GuestFault),
}

/// A failure on our side.
#[derive(Debug)]
pub(crate) enum HaasDomainFault {
    Files { path: PathBuf, error: io::Error },
    Tool { command: String, stderr: String },
    Qemu { command: String, error: String },
    Firecracker { request: String, error: String },
    Spawn(io::Error),
}

/// A failure the guest caused.
#[derive(Debug)]
pub(crate) enum GuestFault {
    Deadline {
        waiting_for: String,
        after: Duration,
    },
    /// Something in the guest broke a channel's protocol, or stopped answering on it.
    Protocol {
        channel: String,
        detail: String,
    },
    Command {
        line: String,
        output: String,
    },
    /// A power-off or a panic.
    Stopped(String),
    /// QEMU exited on its own.
    Exited {
        status: String,
    },
    /// A workspace archive that won't extract.
    Archive(String),
}

/// Our end of a socket pair, and the VM process's as an fd for it to inherit.
fn socket_pair() -> (UnixStream, OwnedFd) {
    let (ours, theirs) = UnixStream::pair().expect("A socket pair can be made");
    let theirs = theirs
        .into_std()
        .expect("A socket pair's end can be handed on");

    (ours, OwnedFd::from(theirs))
}
