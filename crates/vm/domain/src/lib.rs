//! How a VM is run, checkpointed and restored: QEMU's for workspaces, and
//! Firecracker's for harnesses.

pub mod network;
pub mod shell;

use std::ffi::OsString;
use std::num::{NonZeroU16, NonZeroU32};
use std::os::fd::OwnedFd;
use std::path::Path;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use tokio::net::UnixStream;
use tokio::sync::{Mutex, mpsc};

use self::network::GuestNetwork;
use self::shell::GuestShell;
use file_store::FileStore;
use stream::Stream;

/// How large a VM is.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Resources {
    /// How many virtual CPUs the VM has.
    pub cpus: NonZeroU16,
    /// How much memory the VM has, in mebibytes.
    pub memory_mib: NonZeroU32,
    /// How many gibibytes to add to the base disk on first creation.
    pub disk_gib: NonZeroU32,
}

pub trait Domain: Sized + Send + Sync + 'static {
    type Specification;
    type State;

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

    /// Returns once the guest's shell answers, with each stream the
    /// guest connects on.
    async fn boot(&self) -> Result<mpsc::Receiver<Stream>, Fault>;

    async fn shutdown(&self, forceful: bool) -> Result<(), Fault>;

    async fn checkpoint_and_pause(
        &self,
        remote_checkpoint_root: &str,
        file_store: &impl FileStore,
    ) -> Result<Self::State, Fault>;

    /// Resumes the paused VM.
    async fn resume(&self) -> Result<(), Fault>;

    /// What the domain is doing, as its hypervisor reports it while it runs.
    async fn metadata(&self) -> Result<DomainMetadata, Fault>;

    /// The guest's shell, while it runs.
    fn shell(&self) -> impl Future<Output = Arc<Mutex<dyn GuestShell>>> + Send;

    /// The worker's end of the guest's network card ([`GuestNetwork`]), while
    /// it runs.
    fn network(&self) -> impl Future<Output = Arc<GuestNetwork>> + Send;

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

/// The kernel in an image's directory, which every kind of VM boots directly.
/// Another layer builds and caches images.
pub const IMAGE_KERNEL: &str = "vmlinux";

/// The ext4 root disk in an image's directory, which a created VM's disk
/// starts as a copy of.
pub const IMAGE_ROOTFS: &str = "rootfs.ext4";

/// The tar in an image's directory of what haas needs in a VM's root beyond
/// Alpine and its Python with msgpack: its inittab, its guest programs and the
/// directories a kernel mounts on. It goes on top of a root made from an OCI
/// image.
pub const IMAGE_GUEST_FILES: &str = "guest-files.tar";

/// Our end of a socket pair, and the VM process's as an fd for it to inherit.
pub fn socket_pair() -> (UnixStream, OwnedFd) {
    let (ours, theirs) = UnixStream::pair().expect("A socket pair can be made");
    let theirs = theirs
        .into_std()
        .expect("A socket pair's end can be handed on");

    (ours, OwnedFd::from(theirs))
}
