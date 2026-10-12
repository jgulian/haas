//! Runs every unit in one process, sharing one database pool: the API, the harness manager and
//! the workspace service.

use anyhow::{Context, Result};
use axum::Router;
use clap::Parser;
use haas::{
    api::{self, ApiArgs},
    harness::manager::{self, HarnessManagerArgs},
    network::NetworkManager,
    service::{SharedArgs, shutdown_signal},
    workspace::{self, WorkspaceArgs},
};
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(
    name = "haas",
    version,
    about = "Run every OpenHaaS unit in one process"
)]
struct Cli {
    #[command(flatten)]
    shared: SharedArgs,
    #[command(flatten)]
    api: ApiArgs,
    #[command(flatten)]
    harness: HarnessManagerArgs,
    #[command(flatten)]
    workspace: WorkspaceArgs,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .init();
    let cli = Cli::parse();
    let (database, file_store) = cli.shared.open().await?;
    let network = NetworkManager::new()?;
    let router = Router::new().merge(api::router(database.clone(), file_store.clone()));

    let listen = cli.api.api_listen;
    let listener = TcpListener::bind(listen)
        .await
        .with_context(|| format!("Listen on {listen}"))?;
    tokio::select! {
        served = axum::serve(listener, router) => served?,
        managed = manager::run(database.clone(), file_store.clone(), cli.harness) => managed?,
        ran = workspace::run(database, file_store, network, cli.workspace) => ran?,
        stopped = shutdown_signal() => stopped?,
    }

    Ok(())
}
