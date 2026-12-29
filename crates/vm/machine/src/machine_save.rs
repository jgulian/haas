use std::collections::BTreeMap;

use rmpv::Value;
use serde::{Deserialize, Serialize};

use checkpoint_queue::CheckpointState;

use crate::CapabilityMessage;
use crate::checkpoint_requests::CheckpointRequests;

/// A machine's save: its VM's, its capabilities', its outgoing capability
/// messages', and the checkpoint requests its checkpoint didn't answer.
#[derive(Serialize, Deserialize)]
pub struct MachineSave<S> {
    pub(crate) domain: S,
    pub(crate) capabilities: BTreeMap<String, Value>,
    /// The capability that opened the guest's network.
    pub(crate) network_owner: Option<String>,
    pub(crate) outgoing_capability_messages: (
        CheckpointState<CapabilityMessage>,
        CheckpointState<CapabilityMessage>,
    ),
    pub(crate) checkpoint_requests: CheckpointRequests,
}
