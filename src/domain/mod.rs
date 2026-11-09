//! How a VM is run, checkpointed and restored: QEMU's for workspaces, and Firecracker's for
//! harnesses.

mod capabilities;
mod channel;
mod firecracker;
mod qemu;
mod shell;

use std::{
    io,
    os::fd::OwnedFd,
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

use tokio::net::UnixStream;

pub(crate) use self::{
    capabilities::{
        Capabilities, Capability, Destination, HttpRequest, Match, NetworkRelay, RelayStream,
        Route, Routed, SessionControl, VmControl,
    },
    channel::{CheckpointedReceiver, CheckpointedSender, Sent},
    firecracker::{FirecrackerSpecification, FirecrackerVm},
    qemu::{QemuSpecification, QemuVm, Resources, SaveManifest},
    shell::{GuestCommand, GuestShell},
};

pub(crate) trait Domain: Sized {
    type Specification: DomainSpecification;
    type State;

    async fn boot(
        specification: Self::Specification,
        capabilities: Capabilities,
        directory: &Path,
    ) -> Result<Self, Fault>;

    async fn restore(
        specification: Self::Specification,
        capabilities: Capabilities,
        state: &Self::State,
        directory: &Path,
    ) -> Result<Self, Fault>;

    async fn checkpoint_and_pause(&mut self) -> Result<Self::State, Fault>;

    async fn resume(&mut self, at: SystemTime) -> Result<(), Fault>;

    fn get_capability<C: Capability>(&self) -> Option<&C>;

    async fn kill(self);
}

pub(crate) trait DomainSpecification {
    fn set_time(&mut self, at: SystemTime);

    fn add_channel(&mut self, name: &str);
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
pub(crate) struct GuestFault(pub(crate) String);

pub(crate) const PROGRAMS: &str = "/opt/haas";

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
