use serde::{Deserialize, Serialize};

/// What a user sends a session's agent.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UserMessage {
    /// Joins the running turn, or starts a turn if the agent is idle.
    Steer { text: String },
    /// Ends the running turn, and does nothing if the agent is idle.
    Interrupt,
}
