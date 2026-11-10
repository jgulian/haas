//! What a guest offers the host. Guest tools is in every VM, and it's the one capability that uses
//! the guest's shell.
//!
//! Diagrams, in `diagrams/`: a guest tools request.

#[cfg(test)]
mod tests;

pub(crate) mod guest_tools;
mod list;
mod network_relay;
mod stored_capability;

use std::any::Any;

use async_trait::async_trait;
use serde::{Serialize, de::DeserializeOwned};

use crate::domain::{DomainControl, DomainDrive, DomainSpecification, DriveError};

pub(crate) use self::{
    guest_tools::GuestTools,
    list::{Capabilities, CapabilitiesSave},
    network_relay::{Destination, HttpRequest, Match, NetworkRelay, RelayStream, Route, Routed},
};
use super::{Fault, shell::GuestShell};

#[async_trait]
pub(crate) trait Capability: Any + Send + Sync {
    type State: Serialize + DeserializeOwned;

    // allows the capability to configure the VM and put its files on the drive.
    // called on creation and restore, with the domain off
    fn setup(
        &self,
        kind: SetupKind<'_, Self::State>,
        specification: &mut dyn DomainSpecification,
    ) -> Result<(), DriveError>;

    // called on creation and restore from checkpoint
    fn attach(
        &mut self,
        state: Option<Self::State>,
        domain_control: Box<dyn DomainControl>,
        session_control: Box<dyn SessionControl>,
    );

    // called on boot
    async fn start(&self, shell: &mut dyn GuestShell, log: &str) -> Result<(), Fault>;

    fn save(&self) -> Self::State;
}

pub(crate) enum SetupKind<'a, State> {
    Startup(&'a mut dyn DomainDrive),
    Recover(&'a State),
}

pub(crate) trait SessionControl: Send + Sync {
    fn request_checkpoint(&self, frozen: bool, state_change: VmStateChange);

    // tunnel stuff will go here
}

pub(crate) enum VmStateChange {
    None,
    Boot,
    Shutdown,
    ForceShutdown,
}
