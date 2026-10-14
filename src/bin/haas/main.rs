//! Runs every unit in one process, sharing one database pool: the API, the harness manager and
//! the workspace service.

use anyhow::{Context, Result};
use axum::Router;
use clap::Parser;
use haas::{
    api::{self, ApiArgs},
    capabilities::{CapabilityProvider, NetworkManager},
    harness::manager::{self, HarnessManagerArgs},
    service::{SharedArgs, shutdown_signal},
    workspace::{self, WorkspaceArgs},
};
use tokio::net::TcpListener;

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
    let cli = Cli::parse();
    cli.shared.init_tracing()?;
    let (database, file_store) = cli.shared.open().await?;
    let capability_provider = CapabilityProvider {
        network: NetworkManager::new()?,
    };
    let router = Router::new().merge(api::router(database.clone(), file_store.clone()));

    let listen = cli.api.api_listen;
    let listener = TcpListener::bind(listen)
        .await
        .with_context(|| format!("Listen on {listen}"))?;
    tokio::select! {
        served = axum::serve(listener, router) => served?,
        managed = manager::run(database.clone(), file_store.clone(), cli.harness) => managed?,
        ran = workspace::run(database, file_store, capability_provider, cli.workspace) => ran?,
        stopped = shutdown_signal() => stopped?,
    }

    Ok(())
}
