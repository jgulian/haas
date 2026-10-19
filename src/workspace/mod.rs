//! The workspace service: claims workspaces, builds or restores each one's VM, runs its
//! workspace requests in order, saving the VM to the file store after every request that asks
//! for a checkpoint, hibernates and releases a workspace left idle, answers what file reads and
//! writes it can while hibernated, and takes a final save once it's deleted. It meets the other
//! units through the database and the file store, except that the API connects to its tunnel
//! listener to carry the tunnels of the workspaces it holds, and drives the QEMU backend
//! directly. Start at [`run`]; [`capacity`] tracks what this host has left to give, [`mod@claim`]
//! serves one claim of a workspace, [`save`] names a save's objects and moves them, [`runner`]
//! runs commands inside the guest, [`files`] copies files in and out of it, [`offline`] answers
//! file requests from a hibernation's disk, [`tunnel`] is the tunnel listener, [`vm`] is the VMs
//! behind workspaces, with QEMU as the backend, and [`capabilities`] is what a workspace VM is
//! given beyond the secure core, such as relay networking.
//!
//! A workspace's life under one holder. A holder that loses its lease or fails kills the VM
//! without saving and lets the lease expire, so the next holder restores from the checkpoint.
//!
//! ```mermaid
//! sequenceDiagram
//!     participant DB as Database
//!     participant WS as Workspace service
//!     participant VM as QEMU VM
//!     participant FS as File store
//!     WS->>DB: claim the workspace and take its lease
//!     alt requested
//!         WS->>VM: build from the archive and run the setup script
//!         WS->>VM: snapshot: pause, snapshot the disks, save memory, resume
//!         WS->>FS: upload the save
//!         WS->>DB: mark_ready with the save as checkpoint_pointer
//!     else ready
//!         WS->>FS: fetch the save at checkpoint_pointer
//!         WS->>DB: rollback every answer after checkpoint_through
//!         WS->>FS: download the save files missing locally
//!         WS->>VM: restore the disks and memory
//!     end
//!     loop each queued request, in sequence order, until the workspace is dead
//!         WS->>DB: take the next event
//!         WS->>VM: run the request
//!         opt the request asks for a checkpoint, is a Checkpoint, or workspace_consistency is on
//!             WS->>VM: snapshot
//!             WS->>FS: upload the new files, then the manifest
//!         end
//!         WS->>DB: write the response, moving checkpoint_through in the same transaction
//!         WS->>FS: delete the replaced save's unused objects
//!     end
//!     WS->>VM: hibernate: sync, freeze, snapshot, kill the VM, flatten the disks
//!     WS->>FS: upload the final save
//!     WS->>DB: point the checkpoint at it and release the lease
//! ```
//!
//! A `read_file` request. A running workspace reads through the guest; a hibernated one answers
//! from its saved disk when the guest's answer is certain, finding the writes answered that way
//! first, and restores otherwise.
//!
//! ```mermaid
//! sequenceDiagram
//!     participant HM as Harness manager
//!     participant DB as Database
//!     participant WS as Workspace service
//!     participant Disk as Saved disk
//!     participant VM as QEMU VM
//!     participant FS as File store
//!     HM->>DB: commit the read_file request and its workspace_events row
//!     alt the workspace is running
//!         WS->>DB: take the next event
//!         WS->>VM: files.py read through the guest
//!         VM-->>WS: the file's bytes, or the refusal
//!         WS->>FS: put the bytes under files/{uuid}
//!         WS->>DB: write the response
//!     else the workspace is hibernated
//!         WS->>DB: claim it, roll back past checkpoint_through, take the next event
//!         WS->>FS: download the hibernation's files missing locally
//!         WS->>DB: read the writes answered offline since the save, as pending
//!         WS->>Disk: debugfs stat of each name on the way to the path
//!         alt a pending write put the file there
//!             WS->>DB: write the response with that write's key
//!         else the guest's answer is certain
//!             opt a readable regular file
//!                 WS->>Disk: debugfs dump of the file
//!                 WS->>FS: put it under files/{uuid}
//!             end
//!             WS->>DB: write the response, moving checkpoint_through without a new save
//!         else only the guest can say: a symbolic link, odd permissions or flags
//!             WS->>VM: restore, replay the pending writes, then read as when running
//!         end
//!         opt no request is left
//!             WS->>DB: release the lease, leaving the VM stopped
//!         end
//!     end
//! ```
//!
//! A `write_file` request. A hibernated workspace never changes its saved disk: a write it
//! answers there stays pending until a restore replays it through the guest, before any other
//! request runs.
//!
//! ```mermaid
//! sequenceDiagram
//!     participant HM as Harness manager
//!     participant DB as Database
//!     participant WS as Workspace service
//!     participant Disk as Saved disk
//!     participant VM as QEMU VM
//!     participant FS as File store
//!     HM->>DB: commit the write_file request, naming an uploaded files/{uuid} object
//!     alt the workspace is running
//!         WS->>DB: take the next event
//!         WS->>FS: download the object
//!         WS->>VM: files.py write: create directories, stage beside the file, rename over it
//!         WS->>DB: write the response
//!     else the workspace is hibernated
//!         WS->>DB: claim it, roll back past checkpoint_through, take the next event
//!         WS->>FS: download the hibernation's files missing locally
//!         WS->>DB: read the writes answered offline since the save, as pending
//!         WS->>Disk: debugfs stat of each name on the way to the path
//!         alt the guest's answer is certain, and a write that lands fits
//!             opt the write lands
//!                 WS->>FS: download the object for its size
//!                 WS->>Disk: debugfs stats for the free space
//!                 Note over WS,Disk: the disk is unchanged and the write is pending
//!             end
//!             WS->>DB: write the response, moving checkpoint_through without a new save
//!         else only the guest can say
//!             WS->>VM: restore from the hibernation
//!             loop each write answered offline since the save, in order
//!                 WS->>VM: files.py write
//!                 Note over WS,VM: a different answer from the one given panics
//!             end
//!             WS->>VM: write as when running
//!         end
//!     end
//! ```

pub mod capabilities;
mod capacity;
mod claim;
mod files;
mod offline;
mod runner;
mod save;
pub(crate) mod tunnel;
pub mod vm;

use std::{
    collections::HashMap,
    io::ErrorKind,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
};

use anyhow::{Context, Result};
use chrono::Utc;
use tokio::{
    task::{Id, JoinError, JoinSet},
    time::sleep,
};
use tracing::instrument;
use uuid::Uuid;

use self::{
    capabilities::{CapabilityHandles, CapabilityProvider},
    capacity::Capacity,
    claim::{ClaimEnd, WorkspaceClaim},
    save::Saves,
    tunnel::Tunnels,
    vm::{
        Resources,
        qemu::{Accelerator, Base},
    },
};
use crate::{
    database::{Database, Signal, WorkspaceLease},
    file_store::FileStore,
    timing::{WORKSPACE_LEASE, WORKSPACE_RENEW_INTERVAL},
};

/// The workspace service's flags. They carry a `workspace-` prefix so every unit's flags fit in
/// one command.
#[derive(Debug, clap::Args)]
pub struct WorkspaceArgs {
    /// Where this host keeps guest images, each built the first time a workspace needs it.
    #[arg(long, env = "HAAS_WORKSPACE_IMAGE_ROOT")]
    workspace_image_root: PathBuf,
    /// The image a workspace that names none is built from.
    #[arg(
        long,
        env = "HAAS_WORKSPACE_DEFAULT_IMAGE",
        value_enum,
        default_value_t = Base::default()
    )]
    workspace_default_image: Base,
    /// Where workspaces keep their VMs' files on this host, one directory per workspace
    /// mirroring its objects in the file store.
    #[arg(long, env = "HAAS_WORKSPACE_ROOT")]
    workspace_root: PathBuf,
    /// How QEMU runs guests: `kvm`, or `tcg` where KVM isn't available.
    #[arg(long, env = "HAAS_WORKSPACE_ACCELERATOR", value_enum, default_value_t = Accelerator::Kvm)]
    workspace_accelerator: Accelerator,
    /// How long a workspace waits with no request to answer and no command running before it
    /// hibernates and releases its lease, in seconds. Its next request restores it.
    #[arg(long, env = "HAAS_WORKSPACE_IDLE_TIMEOUT_SECS", default_value_t = 300)]
    workspace_idle_timeout_secs: u64,
    /// How many virtual CPUs this host gives the VMs of the workspaces it holds, all together.
    /// A workspace whose VM doesn't fit in what is left waits for another host, or for this one
    /// to free enough.
    #[arg(long, env = "HAAS_WORKSPACE_CPUS")]
    workspace_cpus: u16,
    /// How much memory, in MiB, this host gives the VMs of the workspaces it holds, all
    /// together, as for `workspace_cpus`.
    #[arg(long, env = "HAAS_WORKSPACE_MEMORY_MIB")]
    workspace_memory_mib: u32,
    /// The GPUs this host can pass through to workspaces, each by its kind, such as
    /// `nvidia-l4`. Repeat it, or separate kinds with commas, once per GPU. Passing GPUs through
    /// isn't supported yet, so none is given out and a workspace that asks for one is never
    /// claimed.
    #[arg(
        long = "workspace-gpu",
        env = "HAAS_WORKSPACE_GPUS",
        value_delimiter = ','
    )]
    workspace_gpus: Vec<String>,
    /// Where this host listens for the API to carry the tunnels of the workspaces it holds. The
    /// API must reach it at the address it binds; port 0 picks a free port.
    #[arg(
        long,
        env = "HAAS_WORKSPACE_TUNNEL_LISTEN",
        default_value = "127.0.0.1:0"
    )]
    workspace_tunnel_listen: SocketAddr,
}

/// Claims workspaces with work as they appear and serves each one on its own task. It claims
/// only workspaces whose VMs fit in the CPUs and memory its held workspaces leave free and ask
/// for no GPU, and frees a workspace's share when its task ends. Each VM's capabilities draw on
/// `capability_provider`. A task that fails logs the failure, stops its VM and lets its lease expire, so
/// the next holder restores the latest save. Meanwhile it serves the tunnels of the workspaces
/// it holds.
///
/// # Errors
/// - The work root can't be created, the tunnel listener can't be bound or fails, or the
///   database fails while claiming.
pub async fn run(
    database: Database,
    file_store: Arc<dyn FileStore>,
    capability_provider: CapabilityProvider,
    args: WorkspaceArgs,
) -> Result<()> {
    tokio::fs::create_dir_all(&args.workspace_root)
        .await
        .context("Create the workspace root")?;
    let (tunnels, listener) = Tunnels::bind(args.workspace_tunnel_listen).await?;
    tokio::select! {
        claimed = claim(database, file_store, capability_provider, &tunnels, args) => claimed,
        served = tunnels.serve(listener) => served,
    }
}

/// Claims workspaces and serves each one on its own task, as [`run`] describes.
///
/// # Errors
/// - The database fails while claiming.
async fn claim(
    database: Database,
    file_store: Arc<dyn FileStore>,
    capability_provider: CapabilityProvider,
    tunnels: &Tunnels,
    args: WorkspaceArgs,
) -> Result<()> {
    let args = Arc::new(args);
    let owner = format!("workspace-service-{}", Uuid::new_v4());
    let mut free = Capacity::new(args.workspace_cpus, args.workspace_memory_mib);
    let mut claims = JoinSet::new();
    let mut reserved = HashMap::new();
    let mut changes = database.subscribe();
    loop {
        while let Some(ended) = claims.try_join_next_with_id() {
            release(ended, &mut reserved, &mut free);
        }
        let checked_at = Utc::now();
        let claimed = database
            .claim_workspace(&owner, WORKSPACE_LEASE, |workspace| free.admits(workspace))
            .await?;
        let Some(lease) = claimed else {
            let expiry = database.next_workspace_lease_expiry(checked_at).await?;
            // A workspace changing or a lease expiring can give it one, and so can a holder
            // ending, which frees what it reserved.
            tokio::select! {
                changed = changes.changed(|signal| matches!(signal, Signal::Workspace(_)), expiry) => changed?,
                Some(ended) = claims.join_next_with_id() => release(ended, &mut reserved, &mut free),
            }
            continue;
        };
        let resources = free.reserve(lease.workspace());
        let database = database.clone();
        let file_store = file_store.clone();
        let capability_provider = capability_provider.clone();
        let tunnels = tunnels.clone();
        let args = args.clone();
        let claim = claims.spawn(async move {
            let workspace = lease.workspace().id;
            if let Err(error) = serve(
                &database,
                file_store.as_ref(),
                &capability_provider,
                &tunnels,
                &args,
                lease,
            )
            .await
            {
                tracing::error!("Workspace {}: {error:#}", workspace.0);
            }
        });
        if let Some(resources) = resources {
            reserved.insert(claim.id(), resources);
        }
    }
}

/// Gives `free` back what the holder that `ended` had reserved in `reserved`, if anything.
fn release(
    ended: Result<(Id, ()), JoinError>,
    reserved: &mut HashMap<Id, Resources>,
    free: &mut Capacity,
) {
    let id = match ended {
        Ok((id, ())) => id,
        Err(error) => error.id(),
    };
    if let Some(resources) = reserved.remove(&id) {
        free.release(resources);
    }
}

/// Holds one claimed workspace until it dies, hibernates, its lease is lost, or something
/// fails, renewing the lease throughout and serving its tunnel through `tunnels`. Whatever ends it, the VM is stopped. A dead
/// workspace's host directory is then removed and it is marked deleted, which releases it; if
/// the removal fails, the lease expires and the next holder cleans up again; a hibernated one's keeps
/// only its save's files and its lease is released; otherwise the directory keeps the latest
/// save's files for a later restore on this host.
#[instrument(skip_all)]
async fn serve(
    database: &Database,
    file_store: &dyn FileStore,
    capability_provider: &CapabilityProvider,
    tunnels: &Tunnels,
    args: &WorkspaceArgs,
    lease: WorkspaceLease,
) -> Result<()> {
    let capability_handles = CapabilityHandles::default();
    let _holding = tunnels.hold(lease.workspace().id, capability_handles.network.clone());
    lease.advertise_tunnel(tunnels.address()).await?;
    let mut claim = WorkspaceClaim::new(
        &lease,
        Saves::new(
            lease.workspace().id,
            args.workspace_root.join(lease.workspace().id.0.to_string()),
        ),
    );
    let ended = tokio::select! {
        ended = claim.lifecycle(database, file_store, capability_provider, &capability_handles, args) => ended,
        lost = keep_renewed(&lease) => lost,
    };
    if let Some(vm) = claim.vm.take()
        && let Err(error) = vm.kill().await
    {
        tracing::error!("Workspace {}: {error:#}", lease.workspace().id.0);
    }

    match ended? {
        ClaimEnd::Dead => {
            remove_directory(claim.saves.directory()).await?;

            lease.mark_deleted().await
        }
        ClaimEnd::Hibernated(manifest) => {
            let removed = manifest.remove_unused_disks(claim.saves.directory()).await;
            lease.release().await?;

            removed
        }
        ClaimEnd::LeaseLost => Ok(()),
    }
}

/// Renews the lease until it's lost.
///
/// # Errors
/// - The database fails.
async fn keep_renewed(lease: &WorkspaceLease) -> Result<ClaimEnd> {
    loop {
        sleep(WORKSPACE_RENEW_INTERVAL).await;
        if !lease.renew(WORKSPACE_LEASE).await? {
            return Ok(ClaimEnd::LeaseLost);
        }
    }
}

async fn remove_directory(path: &Path) -> Result<()> {
    match tokio::fs::remove_dir_all(path).await {
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        removed => removed.with_context(|| format!("Remove {}", path.display())),
    }
}
