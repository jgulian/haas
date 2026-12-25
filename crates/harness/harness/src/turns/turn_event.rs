use serde::{Deserialize, Serialize};

/// What the capability that runs an agent tells its workspace's, on another
/// instance, as a capability message, when the agent's turn starts and ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TurnEvent {
    /// A turn is starting: it's sent when the checkpoint that boots the agent's
    /// VM is requested.
    Started,
    /// The turn ended: it's sent when the checkpoint that shuts the agent's VM
    /// down is requested.
    Ended,
}
