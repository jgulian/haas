//! What a guest offers the host.

use std::any::{Any, type_name};

use async_trait::async_trait;
use rmpv::Value;

use crate::{CapabilityAddress, Control};
use domain::Fault;

/// What a capability is told about its machine.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CapabilityEvent {
    /// A checkpoint is about to be taken of the running VM, before the VM is
    /// booted or shut down for it. The checkpoint waits for the capability,
    /// which is given the messages its guest channels bring meanwhile. The
    /// checkpoint may still not commit.
    CheckpointPreStateChange,
    /// The VM is as the checkpoint is going to hold it, booted or shut down if
    /// the checkpoint asked for that. It comes before the VM is paused and the
    /// capability is saved, at every checkpoint. The checkpoint may still not
    /// commit.
    CheckpointPostStateChange,
    /// The checkpoint with this ID, which holds the capability's save, is
    /// committed: every instance of its session saved into it, so it can't be
    /// abandoned any more. It comes before the machine runs on from that
    /// checkpoint, both to the capability that saved and to one restored from
    /// the save, so the same checkpoint can come more than once.
    CheckpointComplete(i64),
}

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

    /// Does what the capability has to about `event`.
    async fn on_event(&self, event: CapabilityEvent) -> Result<(), Fault>;
}
