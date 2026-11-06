//! What a guest offers the host. Guest tools is in every VM, and it's the one capability that uses
//! the guest's shell.
//!
//! Diagrams, in `diagrams/`: a guest tools request.

mod guest_tools;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub(crate) use self::guest_tools::GuestTools;
use super::{
    GuestFault,
    channel::{Channels, CheckpointedReceiver, CheckpointedSender},
    network_relay::NetworkRelay,
    shell::GuestShell,
};

#[async_trait]
pub(super) trait Capability: Send + Sync {
    fn channel() -> &'static str
    where
        Self: Sized;

    fn attach(
        to_guest: CheckpointedSender<Value>,
        from_guest: CheckpointedReceiver<Value>,
        save: Option<Value>,
    ) -> Self
    where
        Self: Sized;

    async fn install(&self, shell: &mut dyn GuestShell) -> Result<(), GuestFault>;

    async fn start(&self, shell: &mut dyn GuestShell, log: &str) -> Result<(), GuestFault>;

    fn save(&self) -> Value;
}

#[derive(Default)]
pub(crate) struct Capabilities {
    guest_tools: Option<GuestTools>,
    network_relay: Option<NetworkRelay>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(super) struct CapabilitiesSave {
    guest_tools: Option<Value>,
    network_relay: Option<Value>,
}

impl Capabilities {
    pub(super) fn restore(channels: &Channels, save: CapabilitiesSave) -> Capabilities {
        Capabilities {
            guest_tools: save.guest_tools.map(|save| {
                let (to_guest, from_guest) = channels.open(GuestTools::channel());
                GuestTools::attach(to_guest, from_guest, Some(save))
            }),
            network_relay: save.network_relay.map(|save| {
                let (to_guest, from_guest) = channels.open(NetworkRelay::channel());
                NetworkRelay::attach(to_guest, from_guest, Some(save))
            }),
        }
    }

    pub(super) fn add_guest_tools(&mut self, guest_tools: GuestTools) {
        assert!(self.guest_tools.is_none(), "Guest tools is added once");
        self.guest_tools = Some(guest_tools);
    }

    pub(super) fn add_network_relay(&mut self, network_relay: NetworkRelay) {
        assert!(
            self.network_relay.is_none(),
            "The network relay is added once"
        );
        self.network_relay = Some(network_relay);
    }

    pub(super) fn guest_tools(&self) -> Option<&GuestTools> {
        self.guest_tools.as_ref()
    }

    pub(super) fn guest_tools_mut(&mut self) -> Option<&mut GuestTools> {
        self.guest_tools.as_mut()
    }

    pub(crate) fn network_relay(&self) -> Option<&NetworkRelay> {
        self.network_relay.as_ref()
    }

    pub(super) fn network_relay_mut(&mut self) -> Option<&mut NetworkRelay> {
        self.network_relay.as_mut()
    }

    pub(super) async fn install(&self, shell: &mut dyn GuestShell) -> Result<(), GuestFault> {
        if let Some(guest_tools) = &self.guest_tools {
            guest_tools.install(shell).await?;
        }
        if let Some(network_relay) = &self.network_relay {
            network_relay.install(shell).await?;
        }

        Ok(())
    }

    pub(super) async fn start(
        &self,
        shell: &mut dyn GuestShell,
        log: &str,
    ) -> Result<(), GuestFault> {
        if let Some(guest_tools) = &self.guest_tools {
            guest_tools.start(shell, log).await?;
        }
        if let Some(network_relay) = &self.network_relay {
            network_relay.start(shell, log).await?;
        }

        Ok(())
    }

    pub(super) fn save(&self) -> CapabilitiesSave {
        CapabilitiesSave {
            guest_tools: self.guest_tools.as_ref().map(Capability::save),
            network_relay: self.network_relay.as_ref().map(Capability::save),
        }
    }
}
