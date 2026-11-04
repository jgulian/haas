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
    channel::{ChannelEnd, ChannelName, Channels},
    http_relay::HttpRelay,
    shell::GuestShell,
};

#[async_trait]
pub(super) trait Capability: Send + Sync {
    fn channel() -> ChannelName
    where
        Self: Sized;

    fn attach(channel: ChannelEnd, save: Option<Value>) -> Self
    where
        Self: Sized;

    async fn install(&self, shell: &mut dyn GuestShell) -> Result<(), GuestFault>;

    async fn start(&self, shell: &mut dyn GuestShell, log: &str) -> Result<(), GuestFault>;

    fn save(&self) -> Value;
}

#[derive(Default)]
pub(super) struct Capabilities {
    guest_tools: Option<GuestTools>,
    http_relay: Option<HttpRelay>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub(super) struct CapabilitiesSave {
    guest_tools: Option<Value>,
    http_relay: Option<Value>,
}

impl Capabilities {
    pub(super) fn channels() -> [ChannelName; 2] {
        [GuestTools::channel(), HttpRelay::channel()]
    }

    pub(super) fn restore(channels: &Channels, save: CapabilitiesSave) -> Capabilities {
        Capabilities {
            guest_tools: save
                .guest_tools
                .map(|save| GuestTools::attach(channels.end(GuestTools::channel()), Some(save))),
            http_relay: save
                .http_relay
                .map(|save| HttpRelay::attach(channels.end(HttpRelay::channel()), Some(save))),
        }
    }

    pub(super) fn add_guest_tools(&mut self, guest_tools: GuestTools) {
        assert!(self.guest_tools.is_none(), "Guest tools is added once");
        self.guest_tools = Some(guest_tools);
    }

    pub(super) fn add_http_relay(&mut self, http_relay: HttpRelay) {
        assert!(self.http_relay.is_none(), "The HTTP relay is added once");
        self.http_relay = Some(http_relay);
    }

    pub(super) fn guest_tools(&self) -> Option<&GuestTools> {
        self.guest_tools.as_ref()
    }

    pub(super) fn guest_tools_mut(&mut self) -> Option<&mut GuestTools> {
        self.guest_tools.as_mut()
    }

    pub(super) fn http_relay(&self) -> Option<&HttpRelay> {
        self.http_relay.as_ref()
    }

    pub(super) fn http_relay_mut(&mut self) -> Option<&mut HttpRelay> {
        self.http_relay.as_mut()
    }

    pub(super) async fn install(&self, shell: &mut dyn GuestShell) -> Result<(), GuestFault> {
        if let Some(guest_tools) = &self.guest_tools {
            guest_tools.install(shell).await?;
        }
        if let Some(http_relay) = &self.http_relay {
            http_relay.install(shell).await?;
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
        if let Some(http_relay) = &self.http_relay {
            http_relay.start(shell, log).await?;
        }

        Ok(())
    }

    pub(super) fn save(&self) -> CapabilitiesSave {
        CapabilitiesSave {
            guest_tools: self.guest_tools.as_ref().map(Capability::save),
            http_relay: self.http_relay.as_ref().map(Capability::save),
        }
    }
}
