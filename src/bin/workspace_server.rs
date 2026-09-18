mod server_options;

use std::path::PathBuf;

use anyhow::{Context, Result};
use clap::Parser;
use haas::workspace::remote::api;
use server_options::LocalWorkspaceOptions;
use tokio::net::TcpListener;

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
    local: LocalWorkspaceOptions,
}

#[tokio::main]
async fn main() -> Result<()> {
    let options = Options::parse();
    let manager = options
        .local
        .into_config()
        .create(&options.state_dir.join("workspaces"))
        .await?;
    let listener = TcpListener::bind((options.host, options.port)).await?;
    println!(
        "Haas workspace server listening on http://{}",
        listener.local_addr()?
    );

    axum::serve(listener, api::router(manager, 64 * 1024 * 1024))
        .with_graceful_shutdown(async {
            if let Err(error) = tokio::signal::ctrl_c().await {
                eprintln!("Failed to listen for shutdown: {error}");
            }
        })
        .await
        .context("Serve workspace requests")
}
