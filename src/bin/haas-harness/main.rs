//! Runs the harness manager alone.

use anyhow::Result;
use clap::Parser;
use haas::{
    harness::manager::{self, HarnessManagerArgs},
    service::{SharedArgs, shutdown_signal},
};
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(
    name = "haas-harness",
    version,
    about = "Run the OpenHaaS harness manager"
)]
struct Cli {
    #[command(flatten)]
    shared: SharedArgs,
    #[command(flatten)]
    harness: HarnessManagerArgs,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .init();
    let cli = Cli::parse();
    let (database, file_store) = cli.shared.open().await?;
    tokio::select! {
        managed = manager::run(database, file_store, cli.harness) => managed?,
        stopped = shutdown_signal() => stopped?,
    }

    Ok(())
}
