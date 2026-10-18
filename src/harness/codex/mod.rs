//! Codex, run unmodified as `codex app-server`. The harness manager drives its turns over the
//! app-server protocol, and answers its model calls through [`super::relay::model`]. Start at
//! [`app_server::AppServer::start`].
mod app_server;
#[cfg(test)]
mod tests;
