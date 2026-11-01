//! How a VM is run, checkpointed and restored. The workspace picks a kind of domain, and doesn't
//! know how it works.

mod capabilities;
mod channel;
mod qemu;

use std::{
    io,
    path::{Path, PathBuf},
    time::{Duration, SystemTime},
};

pub(crate) use self::{
    channel::{ChannelEnd, ChannelName},
    qemu::VmFiles,
};

/// A VM that boots, checkpoints and restores.
pub(crate) trait Domain: Sized {
    type Spec;
    type Image;
    type Save;

    /// Returns once the guest is ready, with its clock at `at` and a workspace holding
    /// `archive`.
    async fn boot(
        spec: &Self::Spec,
        image: &Self::Image,
        archive: Option<&Path>,
        files: VmFiles,
        at: SystemTime,
    ) -> Result<Self, Fault>;

    /// Loads the save, with the VM paused until `resume`.
    async fn restore(save: &Self::Save, files: VmFiles) -> Result<Self, Fault>;

    /// Pauses the VM and returns its save. The VM stays paused until `resume`.
    async fn checkpoint(&mut self) -> Result<Self::Save, Fault>;

    /// Resumes the paused VM, with the guest's clock set to `at`.
    async fn resume(&mut self, at: SystemTime) -> Result<(), Fault>;

    /// Resolves if the guest stops on its own.
    async fn exited(&mut self) -> GuestFault;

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
