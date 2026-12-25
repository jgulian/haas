//! What a guest offers the host. Guest tools is in every VM, and it's the one
//! capability that uses the guest's shell.

use std::any::{Any, type_name};

use async_trait::async_trait;
use rmpv::Value;

use crate::{CapabilityAddress, Control};
use domain::Fault;

#[async_trait]
pub trait Capability: Any + Send + Sync {
    /// Identifies this capability in saves and enforces that each capability is
    /// added once.
    fn name() -> &'static str
    where
        Self: Sized,
    {
        type_name::<Self>()
    }

    /// Loads the capability from its config or a value previously returned by
    /// [`Capability::save`], bound to `control`.
    fn load(state: Value, control: Control) -> Self
    where
        Self: Sized;

    /// Serializes the capability's state with serde into a msgpack value for
    /// checkpointing.
    fn save(&self) -> Value;

    /// Connects the capability to its machine and drive before the VM boots.
    fn on_prepare(&mut self) -> Result<(), Fault>;

    /// Starts the guest side of the capability after the VM boots.
    async fn on_boot(&self) -> Result<(), Fault>;

    async fn on_channel_message(&self, channel: &str, _message: Value) -> Result<(), Fault>;

    async fn on_capability_message(
        &self,
        machine: CapabilityAddress,
        _message: Value,
    ) -> Result<(), Fault>;

    /// Takes `packet`, an IPv4 packet the guest sent on its network card. Only
    /// the capability that opened the network ([`Control::open_network`]) is
    /// given packets.
    async fn on_packet(&self, _packet: Vec<u8>) {
        panic!("Only the capability that opened the network is given packets");
    }

    /// Learns the ID of a committed checkpoint that holds the capability's
    /// save: every instance of its session saved into it, so it can't be
    /// abandoned any more. It's called before the machine runs on from that
    /// checkpoint, both on the capability that saved and on one restored
    /// from the save, so the same checkpoint can be told more than once. Does
    /// nothing by default.
    async fn checkpoint_complete(&self, _checkpoint: i64) {}
}
