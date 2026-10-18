//! Codex, run unmodified as `codex app-server`. The harness manager drives its turns over the
//! app-server protocol, answers its model calls through [`super::relay::model`], runs its
//! commands in the workspace as its exec-server, and logs what Codex commits from its
//! [`rollout`] files. Start at [`app_server::AppServer::start`].
mod app_server;
mod exec_server;
#[cfg(test)]
mod host_workspace;
mod rollout;
#[cfg(test)]
mod tests;
