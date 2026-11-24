use serde::{Deserialize, Serialize};

/// What a [`super::HarnessCapability`] tells each capability in its
/// configuration's [`super::HarnessConfiguration::turn_listeners`], as a
/// capability message, when the agent's turn starts and ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TurnEvent {
    /// A turn is starting: it's sent when the harness requests the checkpoint
    /// that boots its VM.
    Started,
    /// The turn ended: it's sent when the harness requests the checkpoint that
    /// shuts its VM down.
    Ended,
}
