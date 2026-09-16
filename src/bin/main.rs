use haas::harness::HarnessType;
use std::{collections::HashMap, path::PathBuf, sync::Arc};

use anyhow::{Context, Result};
use axum::Router;
use haas::{
    database::{Database, SqliteStore},
    harness::{
        manager::HarnessManager,
        opencode::{OpenCode, OpenCodeConfig},
    },
    session::manager::SessionManager,
    workspace::{WorkspaceConfig, local::LocalWorkspaceManager},
};
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> Result<()> {
    let state_dir = PathBuf::from(".haas/state");
    let harness_dir = state_dir.join("opencode");

    tokio::fs::create_dir_all(&harness_dir).await?;
    let database = Database::new(Arc::new(
        SqliteStore::open(state_dir.join("haas.sqlite")).await?,
    ));
    let workspaces = Arc::new(LocalWorkspaceManager::new(
        state_dir.join("workspaces"),
        WorkspaceConfig::default(),
    )?);
    let port: u16 = std::env::var("HAAS_PORT")
        .unwrap_or_else(|_| "8787".into())
        .parse()
        .context("Invalid HAAS_PORT")?;
    let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, port)).await?;
    let service_url = format!("http://{}", listener.local_addr()?);
    let mut app = Router::new();
    let opencode = OpenCode::new(
        OpenCodeConfig {
            binary: ".haas/bin/opencode".into(),
            directory: harness_dir,
            plugin: ".haas/build/plugin.js".into(),
            service_url: service_url.parse()?,
        },
        &mut app,
        database.clone(),
        workspaces.clone(),
    )
    .await?;
    let harnesses: HashMap<HarnessType, Box<dyn HarnessManager>> = HashMap::from([(
        HarnessType::OpenCode,
        Box::new(opencode) as Box<dyn HarnessManager>,
    )]);
    let sessions = SessionManager::new(database, harnesses, workspaces);

    println!("HaaS listening on {service_url}");
    let result = axum::serve(listener, app)
        .with_graceful_shutdown(async {
            if let Err(error) = tokio::signal::ctrl_c().await {
                eprintln!("Failed to listen for shutdown: {error}");
            }
        })
        .await;

    drop(sessions);

    result.context("Serve HaaS HTTP requests")
}
