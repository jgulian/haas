mod server_options;

use haas::harness::HarnessType;
use std::{collections::HashMap, path::PathBuf, sync::Arc};

use anyhow::{Context, Result};
use axum::Router;
use clap::Parser;
use haas::{
    database::Database,
    harness::{
        manager::HarnessManager,
        opencode::{OpenCode, OpenCodeConfig},
    },
    session::{api, manager::SessionManager},
    workspace::{WorkspaceData, manager::WorkspaceManager, remote::proxy::ProxyWorkspaceManager},
};
use server_options::{DatabaseOptions, LocalWorkspaceOptions};
use tokio::net::TcpListener;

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
    let options = Options::parse();
    let local = if options.workspace_url.is_none() {
        Some(options.local.into_config().await?)
    } else {
        None
    };

    let database = options
        .database
        .open(
            Some(options.state_dir.join("haas.sqlite")),
            options.workspace_url.is_some(),
        )
        .await?;
    let workspaces: Arc<dyn WorkspaceManager<Data = WorkspaceData>> = match options.workspace_url {
        Some(ref url) => Arc::new(ProxyWorkspaceManager::new(url.clone())?),
        None => {
            local
                .context("Missing local workspace configuration")?
                .create(&options.state_dir.join("workspaces"), database.clone())
                .await?
        }
    };
    serve(
        database,
        options.state_dir,
        options.host,
        options.port,
        options.opencode_binary,
        options.opencode_plugin,
        workspaces,
    )
    .await
}

async fn serve(
    database: Database,
    state_dir: PathBuf,
    host: std::net::Ipv4Addr,
    port: u16,
    opencode_binary: PathBuf,
    opencode_plugin: PathBuf,
    workspaces: Arc<dyn WorkspaceManager<Data = WorkspaceData>>,
) -> Result<()> {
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
    let mut app = Router::new();
    let opencode = OpenCode::new(
        OpenCodeConfig {
            binary: opencode_binary,
            directory: harness_dir,
            plugin: opencode_plugin,
            service_url: service_url.parse()?,
        },
        &mut app,
        database.clone(),
        workspaces.clone(),
    )
    .await?;
    let harnesses: HashMap<HarnessType, Box<dyn HarnessManager>> = HashMap::from([(
        HarnessType::OpenCode,
        Box::new(opencode) as Box<dyn HarnessManager>,
    )]);
    let sessions = Arc::new(SessionManager::new(database.clone(), harnesses, workspaces));
    app = app.merge(api::router(sessions.clone(), database, 64 * 1024 * 1024));

    println!("HaaS listening on http://{address}");
    let result = axum::serve(listener, app)
        .with_graceful_shutdown(async {
            if let Err(error) = tokio::signal::ctrl_c().await {
                eprintln!("Failed to listen for shutdown: {error}");
            }
        })
        .await;

    drop(sessions);

    result.context("Serve HaaS HTTP requests")
}
