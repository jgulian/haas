use std::time::SystemTime;

use super::{
    controller::Controller,
    participant::{Manager, Participant},
};
use crate::{coordinator::leasing::Lease, domain::Fault};

/// What a harness worker keeps for the agents it runs.
pub(super) struct HarnessManager;

/// An agent's VM and the harness running in it.
pub(super) struct Harness;

impl Manager for HarnessManager {
    type Participant = Harness;

    async fn create(&self, _lease: &Lease) -> Harness {
        unimplemented!("creating a harness")
    }

    async fn restore(&self, _remote_checkpoint_root: &str) -> Harness {
        unimplemented!("restoring a harness")
    }
}

impl Participant for Harness {
    type Manager = HarnessManager;

    async fn boot(&mut self, _at: SystemTime) -> Result<(), Fault> {
        unimplemented!("booting a harness")
    }

    async fn run(&self, _participant_controller: Controller) -> Result<(), Fault> {
        unimplemented!("running a harness")
    }

    async fn pause_and_checkpoint(&self, _remote_checkpoint_root: &str) -> Result<(), Fault> {
        unimplemented!("checkpointing a harness")
    }

    async fn resume(&self, _at: SystemTime) -> Result<(), Fault> {
        unimplemented!("resuming a harness")
    }

    async fn kill(self) {
        unimplemented!("killing a harness")
    }
}
