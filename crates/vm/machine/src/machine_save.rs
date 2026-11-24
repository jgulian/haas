use std::collections::BTreeMap;
use std::time::SystemTime;

use rmpv::Value;
use serde::{Deserialize, Serialize};

use channel::ChannelState;
use checkpoint_queue::CheckpointState;
use domain::DomainSave;

use crate::CapabilityMessage;

/// A machine's save: its VM's, its capabilities', its channel's, and its
/// outgoing capability messages'.
#[derive(Serialize, Deserialize)]
pub struct MachineSave<S> {
    pub(crate) domain: S,
    pub(crate) capabilities: BTreeMap<String, Value>,
    pub(crate) channel_owners: BTreeMap<String, String>,
    pub(crate) channels: ChannelState,
    pub(crate) outgoing_capability_messages: (
        CheckpointState<CapabilityMessage>,
        CheckpointState<CapabilityMessage>,
    ),
}

impl<S: DomainSave> DomainSave for MachineSave<S> {
    fn system_time(&self) -> SystemTime {
        self.domain.system_time()
    }
}
