mod server_options;

use std::{path::PathBuf, sync::Arc};

use anyhow::{Context, Result};
use clap::Parser;
use haas::{
    database::Database,
    harness::{OpenCode, OpenCodeConfig, opencode_router},
    session::{SessionManager, router as session_router},
    workspace::{LocalWorkspaceManager, ProxyWorkspaceManager, Qemu, WorkspaceManager},
};
use server_options::{DatabaseOptions, LocalWorkspaceOptions};
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(about = "Run the Haas session and harness server")]
struct Options {
    #[arg(long, env = "HAAS_HOST", default_value = "127.0.0.1")]
    host: std::net::Ipv4Addr,

    #[arg(long, env = "HAAS_PORT", default_value_t = 8787)]
    port: u16,

    #[arg(long, env = "HAAS_STATE_DIR", default_value = ".haas/state")]
    state_dir: PathBuf,

    /// Forward workspace operations to this server instead of running local VMs.
    #[arg(long, env = "HAAS_WORKSPACE_URL", conflicts_with_all = ["qemu_image", "qemu_accelerator"])]
    workspace_url: Option<reqwest::Url>,

    #[arg(long, default_value = ".haas/bin/opencode")]
    opencode_binary: PathBuf,

    #[arg(long, default_value = ".haas/build/plugin.js")]
    opencode_plugin: PathBuf,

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
    tokio::fs::create_dir_all(&options.state_dir)
        .await
        .context("Create state directory")?;
    let database_path = Some(options.state_dir.join("haas.sqlite"));
    let (database, workspaces): (Database, Arc<dyn WorkspaceManager>) = match &options.workspace_url
    {
        Some(url) => {
            let database = options.database.open(database_path).await?;
            (database, Arc::new(ProxyWorkspaceManager::new(url.clone())?))
        }
        None => {
            let database = options.database.open(database_path).await?;
            let workspaces = Arc::new(LocalWorkspaceManager::<Qemu>::new(
                database.clone(),
                options.state_dir.join("workspaces"),
                options.local.qemu(),
            )?);
            (database, workspaces)
        }
    };
    serve(options, database, workspaces).await
}

async fn serve(
    options: Options,
    database: Database,
    workspaces: Arc<dyn WorkspaceManager>,
) -> Result<()> {
    let Options {
        host,
        port,
        state_dir,
        opencode_binary,
        opencode_plugin,
        ..
    } = options;
    let harness_dir = state_dir.join("opencode");
    tokio::fs::create_dir_all(&harness_dir).await?;

    let listener = TcpListener::bind((host, port)).await?;
    let address = listener.local_addr()?;
    // OpenCode is in this process's network namespace, even with a wildcard bind.
    let callback_host = if host.is_unspecified() {
        std::net::Ipv4Addr::LOCALHOST
    } else {
        host
    };
    let service_url = format!("http://{callback_host}:{}", address.port());
    let opencode = OpenCode::new(OpenCodeConfig {
        binary: opencode_binary,
        directory: harness_dir,
        plugin: opencode_plugin,
        service_url: service_url.parse()?,
    })
    .await?;
    let sessions = Arc::new(SessionManager::new(
        database.clone(),
        Box::new(opencode),
        workspaces.clone(),
    ));
    let app = session_router(sessions.clone(), 64 * 1024 * 1024).merge(opencode_router(
        database,
        workspaces,
        sessions.clone(),
    ));

    tracing::info!("HaaS listening on http://{address}");
    let result = axum::serve(listener, app)
        .with_graceful_shutdown(async {
            if let Err(error) = tokio::signal::ctrl_c().await {
                tracing::error!("Failed to listen for shutdown: {error}");
            }
        })
        .await;

    drop(sessions);

    result.context("Serve HaaS HTTP requests")
}
