//! Runs the workspace service alone.

use anyhow::Result;
use clap::Parser;
use haas::{
    service::{SharedArgs, shutdown_signal},
    workspace::{
        self, WorkspaceArgs,
        capabilities::{CapabilityProvider, NetworkManager},
    },
};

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
    let cli = Cli::parse();
    cli.shared.init_tracing()?;
    let (database, file_store) = cli.shared.open().await?;
    let capability_provider = CapabilityProvider {
        network: NetworkManager::new()?,
    };
    tokio::select! {
        ran = workspace::run(database, file_store, capability_provider, cli.workspace) => ran?,
        stopped = shutdown_signal() => stopped?,
    }

    Ok(())
}
