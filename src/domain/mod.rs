//! How a VM is run, checkpointed and restored: QEMU's for workspaces, and Firecracker's for
//! harnesses.

mod capabilities;
mod channel;
mod firecracker;
mod network_relay;
mod qemu;
mod shell;

use std::{
    io,
    os::fd::OwnedFd,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use serde_json::Value;
use tokio::{net::UnixStream, sync::Mutex};

use self::{
    capabilities::Capabilities,
    channel::{CheckpointedReceiver, CheckpointedSender},
};
pub(crate) use self::{
    firecracker::{FirecrackerSpecification, FirecrackerVm},
    network_relay::{Destination, HttpRequest, Match, NetworkRelay, RelayStream, Route, Routed},
    qemu::{QemuVm, SaveManifest},
    shell::{GuestCommand, GuestShell},
};

pub(crate) trait Domain: Sized {
    type Specification;
    type Shell: GuestShell;

    async fn boot(
        specification: &Self::Specification,
        directory: &Path,
        at: SystemTime,
    ) -> Result<Self, Fault>;

    fn shell(&self) -> Arc<Mutex<Self::Shell>>;

    fn capabilities(&self) -> &Capabilities;

    fn channel(&self, name: &str) -> (CheckpointedSender<Value>, CheckpointedReceiver<Value>);

    async fn kill(self);
}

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

const PROGRAMS: &str = "/opt/haas";

async fn set_clock(shell: &mut dyn GuestShell, at: SystemTime) -> Result<(), GuestFault> {
    let seconds = at
        .duration_since(UNIX_EPOCH)
        .expect("The session clock is after 1970")
        .as_secs();
    let date = GuestCommand::new(&["date", "-s", &format!("@{seconds}")]);
    shell.run(&date).await?.succeeded(&date)?;

    Ok(())
}

/// Our end of a socket pair, and the VM process's as an fd for it to inherit.
fn socket_pair() -> (UnixStream, OwnedFd) {
    let (ours, theirs) = UnixStream::pair().expect("A socket pair can be made");
    let theirs = theirs
        .into_std()
        .expect("A socket pair's end can be handed on");

    (ours, OwnedFd::from(theirs))
}
