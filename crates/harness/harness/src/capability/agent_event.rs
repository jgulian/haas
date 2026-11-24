use rmpv::Value;
use serde::{Deserialize, Serialize};

use open_responses::Item;

/// What the capability running a session's agent tells the
/// [`super::HarnessCapability`] on its machine, as a capability message. The
/// harness answers with the session's [`crate::UserMessage`]s, each as a
/// capability message to the sender.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum AgentEvent {
    /// The agent can be given user messages. It's sent once after each boot.
    Ready,
    /// The agent's turn ended, and `history` is all of its items so far, oldest
    /// first. The harness shuts the VM down, so the agent is ready again
    /// only after the next boot.
    TurnEnded { history: Vec<Item> },
}

/// The event as the capability message that carries it. It goes through JSON's
/// shape, which keeps each item a map: an [`Item`] is told apart by its `type`
/// field, which msgpack's own encoding of a struct, an array, doesn't keep.
impl From<AgentEvent> for Value {
    fn from(event: AgentEvent) -> Value {
        let json = serde_json::to_value(event).expect("An AgentEvent serializes to JSON");

        rmpv::ext::to_value(json).expect("JSON serializes to msgpack")
    }
}

/// The event a capability message carries, as [`From<AgentEvent>`](Value::from)
/// wrote it.
impl From<Value> for AgentEvent {
    fn from(message: Value) -> AgentEvent {
        let json: serde_json::Value =
            rmpv::ext::from_value(message).expect("An agent sends the harness agent events");

        serde_json::from_value(json).expect("An agent sends the harness agent events")
    }
}

#[cfg(test)]
mod tests;
