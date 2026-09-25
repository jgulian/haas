mod helpers;
mod local;
mod manager;
mod policy;
mod qemu;
mod remote;
mod vm;

pub(crate) const GUEST_WORKSPACE: &str = "/workspace";

pub use local::{LocalWorkspaceManager, Workspace};
pub use manager::{
    WorkspaceData, WorkspaceHint, WorkspaceManager, WorkspaceMetadata, WorkspaceRequest,
};
pub use policy::{
    RefCountedTurnPolicy, ResidencyAction, WorkspaceResidency, WorkspaceResidencyPolicy,
    WorkspaceResidencySource,
};
pub use qemu::{
    Accelerator, CommandOutput, Image, ImageMetadata, Qemu, QemuBuilder, SshConfig, alpine,
};
pub use remote::{ProxyWorkspaceManager, router as remote_router};
pub use vm::{OfflineDisk, OfflineFile, Vm};
