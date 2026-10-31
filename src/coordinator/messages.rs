//! The messages between the user, an agent and its workspace: the user's inputs, the agent's log,
//! and the requests and answers between agent and workspace. It covers sending each one, delivering
//! a request to the handler it names, how far each side has read, and holding an answer back until
//! its requester has taken its local checkpoint.
//!
//! Note: Each request names its handler outside its payload. That's the only part of a message
//! coordinator reads.

use serde_json::Value;

/// One request to a workspace, for the capability it names.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Request {
    pub(crate) id: u64,
    pub(crate) capability: String,
    pub(crate) body: Value,
}

/// A workspace's requests and answers.
pub(crate) trait Messages {
    /// The next request sent to the workspace. Cancel safe.
    async fn next(&self) -> Request;

    /// Sends a request's answer, held back until its requester has taken its local checkpoint.
    async fn answer(&self, request: u64, answer: Value);
}
