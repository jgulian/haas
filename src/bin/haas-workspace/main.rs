//! Runs the workspace service alone.

use anyhow::Result;
use clap::Parser;
use haas::{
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
    let shared = cli.shared.open().await?;
    tokio::select! {
        ran = workspace::run(shared, cli.workspace) => ran?,
        stopped = shutdown_signal() => stopped?,
    }

    Ok(())
}
