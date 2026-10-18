//! Codex, run unmodified as `codex app-server`. The harness manager drives its turns over the
//! app-server protocol, answers its model calls through [`super::relay::model`], and runs its
//! commands in the workspace as its exec-server. Start at [`app_server::AppServer::start`].
mod app_server;
mod exec_server;
#[cfg(test)]
mod host_workspace;
#[cfg(test)]
mod tests;
