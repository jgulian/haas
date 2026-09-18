use haas::harness::HarnessType;
use std::{collections::HashMap, path::PathBuf, sync::Arc};

use anyhow::{Context, Result};
use axum::Router;
use haas::{
    database::{Database, SqliteStore},
    harness::{
        manager::HarnessManager,
        opencode::{OpenCode, OpenCodeConfig},
    },
    session::{api, manager::SessionManager},
    workspace::{
        WorkspaceConfig,
        local::LocalWorkspaceManager,
        qemu::{Qemu, SshConfig},
    },
};
use tokio::net::TcpListener;

#[tokio::main]
async fn main() -> Result<()> {
    let state_dir = PathBuf::from(".haas/state");
    let harness_dir = state_dir.join("opencode");

    tokio::fs::create_dir_all(&harness_dir).await?;
    let database = Database::new(Arc::new(
        SqliteStore::open(state_dir.join("haas.sqlite")).await?,
    ));
    let image =
        PathBuf::from(std::env::var("HAAS_QEMU_IMAGE").unwrap_or_else(|_| ".haas/alpine".into()));
    let accelerator = std::env::var("HAAS_QEMU_ACCELERATOR").unwrap_or_else(|_| "kvm".into());
    let workspaces = Arc::new(LocalWorkspaceManager::<Qemu>::new(
        state_dir.join("workspaces"),
        WorkspaceConfig {
            vm: Qemu::builder()
                .disk(image.join("base.qcow2"))
                .seed(image.join("seed.img"))
                .ssh(SshConfig {
                    identity_file: Some(image.join("id_ed25519")),
                    ..Default::default()
                })
                .accelerator(accelerator),
            ..Default::default()
        },
    )?);
    let port: u16 = std::env::var("HAAS_PORT")
        .unwrap_or_else(|_| "8787".into())
        .parse()
        .context("Invalid HAAS_PORT")?;
    let host: std::net::Ipv4Addr = std::env::var("HAAS_HOST")
        .unwrap_or_else(|_| "127.0.0.1".into())
        .parse()
        .context("Invalid HAAS_HOST")?;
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
            binary: ".haas/bin/opencode".into(),
            directory: harness_dir,
            plugin: ".haas/build/plugin.js".into(),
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
