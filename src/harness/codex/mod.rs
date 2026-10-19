//! Codex, run unmodified as `codex app-server`. The harness manager drives its turns over the
//! app-server protocol, answers its model calls through [`super::relay::model`], runs its
//! commands in the workspace as its exec-server, and logs what Codex commits from its
//! [`rollout`] files, from which [`rebuild`] brings the threads back. Start at
//! [`app_server::AppServer::start`].
mod app_server;
pub(crate) mod exec_protocol;
pub(crate) mod exec_server;
#[cfg(test)]
mod host_workspace;
mod rebuild;
mod rollout;
#[cfg(test)]
mod tests;

use serde::{Deserialize, Serialize};

/// The model's tool call that a request to the workspace or the client runs for, as Codex names
/// it. It is the request's `native` in the log, which matches the request's result to the call's
/// line in the thread's rollout.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct CodexToolCall {
    thread: String,
    call_id: String,
}
