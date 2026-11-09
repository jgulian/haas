//! What a guest offers the host. Guest tools is in every VM, and it's the one capability that uses
//! the guest's shell.
//!
//! Diagrams, in `diagrams/`: a guest tools request.

#[cfg(test)]
mod tests;

mod guest_tools;
mod list;
mod network_relay;
mod stored_capability;

use std::any::Any;

use async_trait::async_trait;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;

use crate::domain::DomainSpecification;

pub(crate) use self::{
    guest_tools::GuestTools,
    list::{Capabilities, CapabilitiesSave},
    network_relay::{Destination, HttpRequest, Match, NetworkRelay, RelayStream, Route, Routed},
};
use super::{
    GuestFault,
    channel::{CheckpointedReceiver, CheckpointedSender},
    shell::GuestShell,
};

#[async_trait]
pub(crate) trait Capability: Any + Send + Sync {
    type State: Serialize + DeserializeOwned;

    // allows the capability to configure the VM.
    fn setup(&self, state: Option<&Self::State>, specification: &mut dyn DomainSpecification);

    // called on creation and restore from checkpoint
    fn attach(
        &mut self,
        state: Option<Self::State>,
        vm_control: Box<dyn VmControl>,
        session_control: Box<dyn SessionControl>,
    );

    // called on setup boot
    async fn install(&self, shell: &mut dyn GuestShell) -> Result<(), GuestFault>;

    // called on boot
    async fn start(&self, shell: &mut dyn GuestShell, log: &str) -> Result<(), GuestFault>;

    fn save(&self) -> Self::State;
}

pub(crate) trait VmControl: Send + Sync {
    fn connect_channel(
        &self,
        name: &str,
    ) -> (CheckpointedSender<Value>, CheckpointedReceiver<Value>);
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
