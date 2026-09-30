//! Runs the API alone.

use anyhow::Result;
use clap::Parser;
use haas::{
    api::{self, ApiArgs, ApiConfig},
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
    let shared = cli.shared.open().await?;

    api::run(ApiConfig::new(shared, cli.api), shutdown_signal()).await
}
