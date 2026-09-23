use std::{path::Path, sync::Arc};

use anyhow::Result;
use haas::{
    database::Database,
    harness::opencode::{OpenCode, OpenCodeConfig},
    workspace::WorkspaceManager,
};
use tokio::{net::TcpListener, task::JoinHandle};

pub(crate) struct Server(JoinHandle<()>);

impl Drop for Server {
    fn drop(&mut self) {
        self.0.abort();
    }
}

pub(crate) async fn start<W: WorkspaceManager + 'static>(
    binary: impl AsRef<Path>,
    directory: &Path,
    plugin: impl AsRef<Path>,
    database: Database,
    workspaces: Arc<W>,
) -> Result<(OpenCode, Server, String)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let service_url = format!("http://{}", listener.local_addr()?).parse()?;

    let harness = OpenCode::new(OpenCodeConfig {
        binary: binary.as_ref().to_owned(),
        directory: directory.to_owned(),
        plugin: plugin.as_ref().to_owned(),
        service_url,
    })
    .await?;

    let sessions = Arc::new(haas::session::SessionManager::new(
        database.clone(),
        Default::default(),
        workspaces.clone(),
    ));
    let app = haas::harness::opencode::api::router(database, workspaces, sessions);
    let url = format!("http://{}", listener.local_addr()?);
    let server = Server(tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    }));

    Ok((harness, server, url))
}
