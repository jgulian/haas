pub mod local;
mod manager;
mod policy;
pub mod qemu;
pub mod remote;
pub mod scripted;
mod vm;

pub use local::{LocalConfig, LocalWorkspaceManager, Workspace, WorkspaceConfig};
pub use manager::{
    WorkspaceData, WorkspaceHint, WorkspaceManager, WorkspaceMetadata, WorkspaceRequest,
};
pub use policy::{
    RefCountedTurnPolicy, ResidencyAction, WorkspaceResidency, WorkspaceResidencyPolicy,
    WorkspaceResidencySource,
};
pub use vm::{OfflineDisk, Vm};
