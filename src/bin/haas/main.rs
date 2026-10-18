//! Runs every unit in one process, sharing one database pool: the API and the workspace service.

use anyhow::Result;
use clap::Parser;
use haas::{
    api::{self, ApiArgs},
    service::{SharedArgs, shutdown_signal},
    workspace::{self, WorkspaceArgs},
};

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
    workspace: WorkspaceArgs,
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    cli.shared.init_tracing()?;
    let (database, file_store) = cli.shared.open().await?;
    tokio::select! {
        served = api::run(
            cli.api.api_listen,
            database.clone(),
            file_store.clone(),
            shutdown_signal(),
        ) => served?,
        ran = workspace::run(database, file_store, cli.workspace) => ran?,
    }

    Ok(())
}
