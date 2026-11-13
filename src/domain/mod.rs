//! How a VM is run, checkpointed and restored: QEMU's for workspaces, and Firecracker's for
//! harnesses.

#[cfg(test)]
mod tests;

mod capabilities;
mod channel;
mod disk;
mod firecracker;
mod qemu;
mod shell;

use std::{
    ffi::OsString,
    os::fd::OwnedFd,
    path::Path,
    time::{SystemTime, UNIX_EPOCH},
};

use rmpv::Value;
use tokio::net::UnixStream;

pub(crate) use self::{
    capabilities::{
        Capabilities, Capability, Destination, GuestTools, HttpRequest, Match, NetworkRelay,
        RelayStream, Route, Routed, SessionControl, SetupKind,
    },
    firecracker::{FirecrackerSpecification, FirecrackerVm},
    qemu::{QemuSpecification, QemuVm, Resources},
    shell::{GuestCommand, GuestShell},
};
use crate::{
    storage::file_store::FileStore,
    util::checkpoint_queue::{CheckpointedReceiver, CheckpointedSender},
};

pub(crate) trait Domain: Sized {
    type Specification: DomainSpecification;
    type Control: DomainControl;
    type State: DomainSave;

    async fn create(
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

    async fn boot(&self, at: SystemTime) -> Result<(), Fault>;

    async fn shutdown(&self) -> Result<(), Fault>;

    async fn checkpoint_and_pause(
        &self,
        remote_checkpoint_root: &str,
        file_store: &impl FileStore,
    ) -> Result<Self::State, Fault>;

    async fn resume(&self, at: SystemTime) -> Result<(), Fault>;

    /// What the domain is doing, as its hypervisor reports it while it runs.
    async fn metadata(&self) -> Result<DomainMetadata, Fault>;

    fn control(&mut self) -> &mut Self::Control;

    fn get_capability<C: Capability>(&self) -> Option<&C>;

    async fn kill(self);
}

/// What a domain reports about itself.
#[derive(Debug, PartialEq)]
pub(crate) struct DomainMetadata {
    pub(crate) state: DomainState,
}

/// Where a domain is in running.
#[derive(Debug, PartialEq)]
pub(crate) struct DomainState {
    pub(crate) paused: bool,
}

pub(crate) trait DomainControl: Send + Sync {
    fn connect_channel(
        &self,
        name: &str,
    ) -> (CheckpointedSender<Value>, CheckpointedReceiver<Value>);

    // None if domain is online
    // Some if domain is shutdown or hibernated
    fn drive(&mut self) -> Option<&mut dyn DomainDrive>;
}

pub(crate) trait DomainDrive {
    fn read(&self, path: &Path) -> Result<Vec<u8>, DriveError>;

    fn write(&mut self, path: &Path, contents: &[u8]) -> Result<(), DriveError>;

    fn create_directory(&mut self, path: &Path) -> Result<(), DriveError>;

    fn remove_directory(&mut self, path: &Path) -> Result<(), DriveError>;

    fn remove_file(&mut self, path: &Path) -> Result<(), DriveError>;

    fn metadata(&self, path: &Path) -> Result<DriveMetadata, DriveError>;

    fn read_directory(&self, path: &Path) -> Result<Vec<DriveEntry>, DriveError>;

    fn set_owner(&mut self, path: &Path, uid: u32, gid: u32) -> Result<(), DriveError>;

    fn set_mode(&mut self, path: &Path, mode: u32) -> Result<(), DriveError>;
}

#[derive(Debug, PartialEq)]
pub(crate) struct DriveMetadata {
    pub(crate) kind: DriveEntryKind,
    pub(crate) size: u64,
    pub(crate) uid: u32,
    pub(crate) gid: u32,
    pub(crate) mode: u32,
}

#[derive(Debug, PartialEq)]
pub(crate) struct DriveEntry {
    pub(crate) name: OsString,
    pub(crate) kind: DriveEntryKind,
}

#[derive(Debug, PartialEq)]
pub(crate) enum DriveEntryKind {
    File,
    Directory,
    Symlink,
    Other,
}

#[derive(Debug)]
pub(crate) enum DriveError {
    NotFound,
    AlreadyExists,
    NotADirectory,
    IsADirectory,
    DirectoryNotEmpty,
    NoSpace,
    InvalidPath,
    Corrupted,
}

pub(crate) trait DomainSpecification {
    fn add_channel(&mut self, name: &str);
}

pub(crate) trait DomainSave {
    /// The host's time when the domain paused for this save.
    fn system_time(&self) -> SystemTime;
}

impl DomainSave for SystemTime {
    fn system_time(&self) -> SystemTime {
        *self
    }
}

/// A failure that isn't a bug. Bugs still panic.
#[derive(Debug)]
pub(crate) enum Fault {
    /// A failure the guest caused.
    Guest(&'static str),
    /// A failure on our side.
    Domain(&'static str),
    /// A failure of a tunnel to another worker, like its other end closing it.
    Tunnel(&'static str),
}

pub(crate) const PROGRAMS: &str = "/opt/haas";

async fn set_clock(shell: &mut dyn GuestShell, at: SystemTime) -> Result<(), Fault> {
    let seconds = at
        .duration_since(UNIX_EPOCH)
        .expect("The session clock is after 1970")
        .as_secs();
    let date = GuestCommand::new(&["date", "-s", &format!("@{seconds}")]);
    shell.run(&date).await?.succeeded()?;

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
