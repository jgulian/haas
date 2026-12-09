//! How a VM is run, checkpointed and restored: QEMU's for workspaces, and
//! Firecracker's for harnesses.

pub mod shell;

use std::ffi::OsString;
use std::os::fd::OwnedFd;
use std::path::Path;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use tokio::net::UnixStream;
use tokio::sync::{Mutex, mpsc};

use self::shell::{GuestCommand, GuestShell};
use file_store::FileStore;
use stream::Stream;

pub trait Domain: Sized + Send + Sync + 'static {
    type Specification;
    type State: DomainSave;

    async fn create(specification: Self::Specification, directory: &Path) -> Result<Self, Fault>;

    /// Also returns each stream the guest connects on when restored into a
    /// running state, which it does once it resumes.
    async fn restore(
        specification: Self::Specification,
        state: &Self::State,
        remote_checkpoint_root: &str,
        file_store: &impl FileStore,
        directory: &Path,
    ) -> Result<(Self, Option<mpsc::Receiver<Stream>>), Fault>;

    /// Returns once the guest's shell answers, with its clock at `at`, with
    /// each stream the guest connects on.
    async fn boot(&self, at: SystemTime) -> Result<mpsc::Receiver<Stream>, Fault>;

    async fn shutdown(&self, forceful: bool) -> Result<(), Fault>;

    async fn checkpoint_and_pause(
        &self,
        remote_checkpoint_root: &str,
        file_store: &impl FileStore,
    ) -> Result<Self::State, Fault>;

    /// Resumes the paused VM without touching the guest's clock, which still
    /// reads the time it paused at.
    async fn resume(&self) -> Result<(), Fault>;

    /// What the domain is doing, as its hypervisor reports it while it runs.
    async fn metadata(&self) -> Result<DomainMetadata, Fault>;

    /// The guest's shell, while it runs.
    fn shell(&self) -> impl Future<Output = Arc<Mutex<dyn GuestShell>>> + Send;

    /// `None` while the domain is online, and `Some` while it's created or shut
    /// down.
    fn drive(&mut self) -> Option<&mut (dyn DomainDrive + 'static)>;
}

/// What a domain reports about itself.
#[derive(Debug, PartialEq)]
pub struct DomainMetadata {
    pub state: DomainState,
}

/// Where a domain is in running.
#[derive(Debug, PartialEq)]
pub struct DomainState {
    pub paused: bool,
}

pub trait DomainDrive {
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
pub struct DriveMetadata {
    pub kind: DriveEntryKind,
    pub size: u64,
    pub uid: u32,
    pub gid: u32,
    pub mode: u32,
}

#[derive(Debug, PartialEq)]
pub struct DriveEntry {
    pub name: OsString,
    pub kind: DriveEntryKind,
}

#[derive(Debug, PartialEq)]
pub enum DriveEntryKind {
    File,
    Directory,
    Symlink,
    Other,
}

#[derive(Debug)]
pub enum DriveError {
    NotFound,
    AlreadyExists,
    NotADirectory,
    IsADirectory,
    DirectoryNotEmpty,
    NoSpace,
    InvalidPath,
    Corrupted,
}

pub trait DomainSave {
    /// The host's time when the domain paused for this save.
    fn system_time(&self) -> SystemTime;
}

/// A failure that isn't a bug. Bugs still panic.
#[derive(Debug)]
pub enum Fault {
    /// A failure the guest caused.
    Guest(&'static str),
    /// A failure on our side.
    Domain(&'static str),
    /// A failure of a tunnel to another worker, like its other end closing it.
    Tunnel(&'static str),
    Unsupported(&'static str),
    /// A model call that failed, with why, as the model's provider said
    /// where it said anything.
    Model(String),
}

pub const PROGRAMS: &str = "/opt/haas";

pub async fn set_clock(shell: &mut impl GuestShell, at: SystemTime) -> Result<(), Fault> {
    let seconds = at
        .duration_since(UNIX_EPOCH)
        .expect("The session clock is after 1970")
        .as_secs();
    let date = GuestCommand::new(&["date", "-s", &format!("@{seconds}")]);
    shell.run(&date).await?.succeeded()?;

    Ok(())
}

/// Our end of a socket pair, and the VM process's as an fd for it to inherit.
pub fn socket_pair() -> (UnixStream, OwnedFd) {
    let (ours, theirs) = UnixStream::pair().expect("A socket pair can be made");
    let theirs = theirs
        .into_std()
        .expect("A socket pair's end can be handed on");

    (ours, OwnedFd::from(theirs))
}
