//! Runs the API alone.

use anyhow::Result;
use clap::Parser;
use haas::{
    api::{self, ApiArgs},
    service::{SharedArgs, shutdown_signal},
};
use tracing_subscriber::EnvFilter;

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
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .init();
    let cli = Cli::parse();
    let (database, file_store) = cli.shared.open().await?;

    api::run(cli.api.api_listen, database, file_store, shutdown_signal()).await
}
