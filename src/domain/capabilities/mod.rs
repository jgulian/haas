//! What a guest offers the host. Guest tools is in every VM, and it's the one capability that uses
//! the guest's shell.
//!
//! Diagrams, in `diagrams/`: a guest tools request.

#[cfg(test)]
mod tests;

mod guest_tools;
mod network_relay;

use std::{any::Any, collections::BTreeMap};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub(crate) use self::{
    guest_tools::GuestTools,
    network_relay::{Destination, HttpRequest, Match, NetworkRelay, RelayStream, Route, Routed},
};
use super::{
    GuestFault,
    channel::{Channels, CheckpointedReceiver, CheckpointedSender},
    shell::GuestShell,
};

#[async_trait]
pub(crate) trait Capability: Any + Send + Sync {
    fn channel(&self) -> &'static str;

    fn attach(
        &mut self,
        to_guest: CheckpointedSender<Value>,
        from_guest: CheckpointedReceiver<Value>,
    );

    async fn install(&self, shell: &mut dyn GuestShell) -> Result<(), GuestFault>;

    async fn start(&self, shell: &mut dyn GuestShell, log: &str) -> Result<(), GuestFault>;

    fn save(&self) -> Value;
}

pub(crate) struct Capabilities {
    added: Vec<Box<dyn Capability>>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(super) struct CapabilitiesSave(BTreeMap<String, Value>);

impl Capabilities {
    pub(super) fn new() -> Capabilities {
        let mut capabilities = Capabilities { added: Vec::new() };
        capabilities.add(GuestTools::default());
        capabilities.add(NetworkRelay::new());

        capabilities
    }

    pub(super) fn add(&mut self, capability: impl Capability) {
        assert!(
            self.added
                .iter()
                .all(|added| added.channel() != capability.channel()),
            "Each capability has its own channel"
        );
        self.added.push(Box::new(capability));
    }

    pub(super) fn get<C: Capability>(&self) -> Option<&C> {
        self.added.iter().find_map(|added| {
            let added: &dyn Any = &**added;
            added.downcast_ref()
        })
    }

    pub(super) async fn start(
        &mut self,
        channels: &Channels,
        shell: &mut dyn GuestShell,
        log: &str,
    ) -> Result<(), GuestFault> {
        for capability in &mut self.added {
            let (to_guest, from_guest) = channels.open(capability.channel());
            capability.attach(to_guest, from_guest);
            capability.install(shell).await?;
            capability.start(shell, log).await?;
        }

        Ok(())
    }

    pub(super) fn save(&self) -> CapabilitiesSave {
        CapabilitiesSave(
            self.added
                .iter()
                .map(|capability| (capability.channel().to_owned(), capability.save()))
                .collect(),
        )
    }
}
