//! Persistent harness sessions on managed workspace VMs.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use axum::Router;
use sqlx::PgPool;
use tokio::net::TcpListener;

use file_store::local::LocalFileStore;
use harness_control::HarnessManager;
use sessions::workers::WorkerKind;
use workspace_control::WorkspaceManager;

pub async fn serve_api(address: SocketAddr, pool: PgPool) {
    // Setup routers and call database setup scripts
    let file_store = Arc::new(LocalFileStore::from_env());
    let sessions_router = sessions::router(pool.clone(), file_store).await;
    let harness_router = harness_control::router(pool.clone()).await;
    // future routers. like tunnel router

    let router = Router::new().merge(sessions_router).merge(harness_router);
    let listener = TcpListener::bind(address)
        .await
        .expect("The API address is free");
    let address = listener
        .local_addr()
        .expect("A bound listener has an address");
    println!("API listening on {address}");

    axum::serve(listener, router)
        .await
        .expect("The API server runs until the process ends");
}

/// Serves agent leases, running at most `slots` agents at once. It never returns.
pub async fn serve_harness(slots: u64, image: PathBuf, pool: PgPool) {
    service_standard::serve(
        WorkerKind::Harness { slots },
        HarnessManager::new(image, pool.clone()).await,
        pool,
    )
    .await;
}

/// Serves workspace leases that fit in `memory_gbs` of memory and `cpus` CPUs. It never returns.
pub async fn serve_workspaces(memory_gbs: u64, cpus: u64, image: PathBuf, pool: PgPool) {
    service_standard::serve(
        WorkerKind::Workspace { memory_gbs, cpus },
        WorkspaceManager::new(image, pool.clone()),
        pool,
    )
    .await;
}
