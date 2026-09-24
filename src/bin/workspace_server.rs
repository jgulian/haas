mod server_options;

use std::{path::PathBuf, sync::Arc};

use anyhow::{Context, Result};
use clap::Parser;
use haas::workspace::{LocalWorkspaceManager, Qemu, remote_router};
use server_options::{DatabaseOptions, LocalWorkspaceOptions};
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(about = "Run the Haas workspace server")]
struct Options {
    #[arg(long, env = "HAAS_HOST", default_value = "127.0.0.1")]
    host: std::net::Ipv4Addr,

    #[arg(long, env = "HAAS_PORT", default_value_t = 8788)]
    port: u16,

    #[arg(long, env = "HAAS_STATE_DIR", default_value = ".haas/workspace-server")]
    state_dir: PathBuf,

    #[command(flatten)]
    database: DatabaseOptions,

    #[command(flatten)]
    local: LocalWorkspaceOptions,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();
    let options = Options::parse();
    let database = options.database.open(None, true).await?;
    let manager = Arc::new(LocalWorkspaceManager::<Qemu>::new(
        database,
        options.state_dir.join("workspaces"),
        options.local.qemu(),
    )?);
    let listener = TcpListener::bind((options.host, options.port)).await?;
    tracing::info!(
        "Haas workspace server listening on http://{}",
        listener.local_addr()?
    );

    axum::serve(listener, remote_router(manager, 64 * 1024 * 1024))
        .with_graceful_shutdown(async {
            if let Err(error) = tokio::signal::ctrl_c().await {
                tracing::error!("Failed to listen for shutdown: {error}");
            }
        })
        .await
        .context("Serve workspace requests")
}
