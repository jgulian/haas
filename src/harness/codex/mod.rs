//! Codex, run unmodified as `codex app-server` in a harness microVM ([`vm`]). The harness manager
//! drives its turns over the app-server protocol, answers its model calls through
//! [`super::relay::model`], runs its commands in the workspace as its exec-server, and logs what
//! Codex commits from its [`rollout`] files, from which [`rebuild`] brings the threads back. A
//! proprietary thread signs its own model calls ([`openai`]). Start at [`tree`].
mod app_server;

pub(crate) mod exec_protocol;
pub(crate) mod exec_server;
mod openai;
mod rebuild;
mod rollout;
#[cfg(test)]
pub(super) mod stand_in_workspace;
#[cfg(test)]
mod tests;
mod tree;
mod vm;

#[cfg(test)]
mod host_workspace;

pub(super) use openai::Login;
pub(super) use tree::CodexHarness;

use serde::{Deserialize, Serialize};

/// The model's tool call that a request to the workspace or the client runs for, as Codex names
/// it. It is the request's `native` in the log, which matches the request's result to the call's
/// line in the thread's rollout.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct CodexToolCall {
    thread: String,
    call_id: String,
}
