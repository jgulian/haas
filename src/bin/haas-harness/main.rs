//! Runs the harness manager alone.

use anyhow::Result;
use clap::Parser;
use haas::{
    harness::manager::{self, HarnessManagerArgs},
    service::{SharedArgs, shutdown_signal},
};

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
    let cli = Cli::parse();
    cli.shared.init_tracing()?;
    let (database, file_store) = cli.shared.open().await?;
    tokio::select! {
        managed = manager::run(database, file_store, cli.harness) => managed?,
        stopped = shutdown_signal() => stopped?,
    }

    Ok(())
}
