use std::collections::{BTreeMap, HashMap};

use rmpv::Value;
use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;

use crate::messages::{Io, Refused};
use machine::CapabilityAddress;

/// Mutable command-tracking state for [`crate::GuestTools`].
#[derive(Default)]
pub(crate) struct State {
    next_id: u64,
    start_response: HashMap<u64, oneshot::Sender<Result<(), Refused>>>,
    completion_notification: HashMap<u64, oneshot::Sender<()>>,
    io_response: HashMap<u64, oneshot::Sender<Result<Io, Refused>>>,
    forwarded_commands: BTreeMap<u64, CapabilityAddress>,
}

/// Serialized checkpoint state for [`State`].
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct GuestToolsSave {
    next_id: u64,
    forwarded_commands: BTreeMap<u64, CapabilityAddress>,
}

impl State {
    /// Restores persisted fields from a value produced by [`State::save`].
    pub(crate) fn load(&mut self, state: Value) {
        let saved: GuestToolsSave =
            rmpv::ext::from_value(state).expect("A capability's save is one it made");
        self.next_id = saved.next_id;
        self.forwarded_commands = saved.forwarded_commands;
    }

    /// Serializes persisted fields for checkpointing.
    pub(crate) fn save(&self) -> Value {
        rmpv::ext::to_value(GuestToolsSave {
            next_id: self.next_id,
            forwarded_commands: self.forwarded_commands.clone(),
        })
        .expect("A capability's save is msgpack")
    }

    /// Allocates the next command ID and registers a waiter for its start
    /// reply.
    pub(crate) fn allocate_start(&mut self) -> (u64, oneshot::Receiver<Result<(), Refused>>) {
        let (sender, receiver) = oneshot::channel();
        let id = self.next_id;
        self.next_id += 1;
        let previous = self.start_response.insert(id, sender);
        assert!(previous.is_none(), "Each command id is allocated once");

        (id, receiver)
    }

    /// Registers an in-flight `io` waiter for `id`, panicking if one is already
    /// waiting.
    pub(crate) fn register_io(&mut self, id: u64) -> oneshot::Receiver<Result<Io, Refused>> {
        let (sender, receiver) = oneshot::channel();
        let previous = self.io_response.insert(id, sender);
        assert!(
            previous.is_none(),
            "Only one io request is in flight for command {id}"
        );

        receiver
    }

    /// Registers a completion waiter for `id`, panicking if one is already
    /// waiting.
    pub(crate) fn register_completion(&mut self, id: u64) -> oneshot::Receiver<()> {
        let (sender, receiver) = oneshot::channel();
        let previous = self.completion_notification.insert(id, sender);
        assert!(
            previous.is_none(),
            "Only one caller waits for completion of command {id}"
        );

        receiver
    }

    /// Removes any pending completion waiter for `id`.
    pub(crate) fn clear_completion(&mut self, id: u64) {
        self.completion_notification.remove(&id);
    }

    /// Records `target` as the owning remote capability for forwarded command
    /// `id`.
    pub(crate) fn track_forwarded(&mut self, id: u64, target: CapabilityAddress) {
        self.forwarded_commands.insert(id, target);
    }

    /// Returns the remote capability owning `id`, removing the mapping when
    /// `remove` is true.
    pub(crate) fn forwarded_target(&mut self, id: u64, remove: bool) -> Option<CapabilityAddress> {
        if remove {
            self.forwarded_commands.remove(&id)
        } else {
            self.forwarded_commands.get(&id).cloned()
        }
    }

    /// Takes the pending start waiter for `id`, if one is registered.
    pub(crate) fn take_start_waiter(
        &mut self,
        id: u64,
    ) -> Option<oneshot::Sender<Result<(), Refused>>> {
        self.start_response.remove(&id)
    }

    /// Takes the pending `io` waiter for `id`, if one is registered.
    pub(crate) fn take_io_waiter(
        &mut self,
        id: u64,
    ) -> Option<oneshot::Sender<Result<Io, Refused>>> {
        self.io_response.remove(&id)
    }

    /// Takes the pending completion waiter for `id`, if one is registered.
    pub(crate) fn take_completion_waiter(&mut self, id: u64) -> Option<oneshot::Sender<()>> {
        self.completion_notification.remove(&id)
    }
}
