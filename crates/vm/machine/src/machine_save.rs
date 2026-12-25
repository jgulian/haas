use std::collections::BTreeMap;

use rmpv::Value;
use serde::{Deserialize, Serialize};

use channel::ChannelState;
use checkpoint_queue::CheckpointState;

use crate::CapabilityMessage;

/// A machine's save: its VM's, its capabilities', its channel's, and its
/// outgoing capability messages'.
#[derive(Serialize, Deserialize)]
pub struct MachineSave<S> {
    pub(crate) domain: S,
    pub(crate) capabilities: BTreeMap<String, Value>,
    pub(crate) channel_owners: BTreeMap<String, String>,
    /// The capability that opened the guest's network.
    pub(crate) network_owner: Option<String>,
    pub(crate) channels: ChannelState,
    pub(crate) outgoing_capability_messages: (
        CheckpointState<CapabilityMessage>,
        CheckpointState<CapabilityMessage>,
    ),
}
