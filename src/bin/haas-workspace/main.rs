//! Runs the workspace service alone.

use anyhow::Result;
use clap::Parser;
use haas::{
    network::NetworkManager,
    service::{SharedArgs, shutdown_signal},
    workspace::{self, WorkspaceArgs},
};
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(
    name = "haas-workspace",
    version,
    about = "Run the OpenHaaS workspace service"
)]
struct Cli {
    #[command(flatten)]
    shared: SharedArgs,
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
    tokio::select! {
        ran = workspace::run(database, file_store, network, cli.workspace) => ran?,
        stopped = shutdown_signal() => stopped?,
    }

    Ok(())
}
