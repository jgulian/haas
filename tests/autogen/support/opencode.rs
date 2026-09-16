use std::{path::Path, sync::Arc};

use anyhow::Result;
use axum::Router;
use haas::{
    database::Database,
    harness::opencode::{OpenCode, OpenCodeConfig},
    workspace::manager::WorkspaceManager,
};
use tokio::{net::TcpListener, task::JoinHandle};

pub struct Server(JoinHandle<()>);

impl Drop for Server {
    fn drop(&mut self) {
        self.0.abort();
    }
}

pub async fn start<W: WorkspaceManager + 'static>(
    binary: impl AsRef<Path>,
    directory: &Path,
    plugin: impl AsRef<Path>,
    database: Database,
    workspaces: Arc<W>,
) -> Result<(OpenCode, Server)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let service_url = format!("http://{}", listener.local_addr()?).parse()?;
    let mut app = Router::new();

    let harness = OpenCode::new(
        OpenCodeConfig {
            binary: binary.as_ref().to_owned(),
            directory: directory.to_owned(),
            plugin: plugin.as_ref().to_owned(),
            service_url,
        },
        &mut app,
        database,
        workspaces,
    )
    .await?;

    let server = Server(tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    }));

    Ok((harness, server))
}
