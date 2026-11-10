//! Persistent harness sessions on managed workspace VMs.

mod api;
mod coordinator;
mod domain;
mod harness;
mod service;
mod storage;
#[cfg(test)]
mod testing;
mod util;

use std::net::SocketAddr;

use coordinator::registry::WorkerKind;

/// Hosts the API on `address`. It never returns.
pub async fn serve_api(address: SocketAddr) {
    api::serve(address).await;
}

/// Serves agent leases, running at most `slots` agents at once. It never returns.
pub async fn serve_harness(slots: u64) {
    service::serve(WorkerKind::Harness { slots }).await;
}

/// Serves workspace leases that fit in `memory_gbs` of memory and `cpus` CPUs. It never returns.
pub async fn serve_workspaces(memory_gbs: u64, cpus: u64) {
    service::serve(WorkerKind::Workspace { memory_gbs, cpus }).await;
}
