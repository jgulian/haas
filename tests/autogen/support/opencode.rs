use std::{path::Path, sync::Arc};

use anyhow::Result;
use haas::{
    database::Database,
    harness::{OpenCode, OpenCodeConfig, opencode_router},
    workspace::WorkspaceManager,
};

use crate::{server::Server, unavailable_harness::UnavailableHarness};

pub(crate) async fn start<W: WorkspaceManager + 'static>(
    binary: impl AsRef<Path>,
    directory: &Path,
    plugin: impl AsRef<Path>,
    database: Database,
    workspaces: Arc<W>,
) -> Result<(OpenCode, Server)> {
    let sessions = Arc::new(haas::session::SessionManager::new(
        database.clone(),
        Box::new(UnavailableHarness),
        workspaces.clone(),
    ));
    let server = Server::start(opencode_router(database, workspaces, sessions)).await?;

    let harness = OpenCode::new(OpenCodeConfig {
        binary: binary.as_ref().to_owned(),
        directory: directory.to_owned(),
        plugin: plugin.as_ref().to_owned(),
        service_url: server.url.parse()?,
    })
    .await?;

    Ok((harness, server))
}
