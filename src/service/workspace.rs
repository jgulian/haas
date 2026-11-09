use std::time::SystemTime;

use super::{
    controller::Controller,
    participant::{Manager, Participant},
};
use crate::{coordinator::leasing::Lease, domain::Fault};

/// What a workspace worker keeps for the workspaces it runs.
pub(super) struct WorkspaceManager;

/// A workspace's VM.
pub(super) struct Workspace;

impl Manager for WorkspaceManager {
    type Participant = Workspace;

    async fn create(&self, _lease: &Lease) -> Workspace {
        unimplemented!("creating a workspace")
    }

    async fn restore(&self, _remote_checkpoint_root: &str) -> Workspace {
        unimplemented!("restoring a workspace")
    }
}

impl Participant for Workspace {
    type Manager = WorkspaceManager;

    async fn boot(&mut self, _at: SystemTime) -> Result<(), Fault> {
        unimplemented!("booting a workspace")
    }

    async fn run(&self, _participant_controller: Controller) -> Result<(), Fault> {
        unimplemented!("running a workspace")
    }

    async fn pause_and_checkpoint(&self, _remote_checkpoint_root: &str) -> Result<(), Fault> {
        unimplemented!("checkpointing a workspace")
    }

    async fn resume(&self, _at: SystemTime) -> Result<(), Fault> {
        unimplemented!("resuming a workspace")
    }

    async fn kill(self) {
        unimplemented!("killing a workspace")
    }
}
