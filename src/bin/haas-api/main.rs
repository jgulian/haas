//! Runs the API alone.

use anyhow::Result;
use clap::Parser;
use haas::{
    api::{self, ApiArgs},
    service::{SharedArgs, shutdown_signal},
};

#[derive(Parser)]
#[command(name = "haas-api", version, about = "Serve the OpenHaaS API")]
struct Cli {
    #[command(flatten)]
    shared: SharedArgs,
    #[command(flatten)]
    api: ApiArgs,
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    cli.shared.init_tracing()?;
    let (database, file_store) = cli.shared.open().await?;

    api::run(cli.api.api_listen, database, file_store, shutdown_signal()).await
}
