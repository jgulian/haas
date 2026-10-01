//! The workspace service: claims workspaces, builds each one's VM, runs its workspace requests
//! in order, and cleans it up once it's deleted. It meets the other units only through the
//! database and the file store, and drives the QEMU backend directly. Start at [`run`];
//! [`runner`] executes tools inside the guest.

mod runner;

use std::{
    io::ErrorKind,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, bail};
use tokio::{process::Command, time::sleep};
use uuid::Uuid;

use self::runner::Runner;

use crate::{
    database::{WorkspaceEvent, WorkspaceLease, WorkspaceRecord, WorkspaceState},
    file_store::ObjectKey,
    harness::contract::{Request, Response},
    service::Shared,
    tools::{WorkspaceRequest, WorkspaceResult},
    vm::{
        Vm, VmDirectory,
        qemu::{Accelerator, Image, Qemu, SshConfig},
    },
};

/// How long a claim lasts without renewal. A service that dies holding a workspace releases it
/// this long after its last renewal.
const LEASE: Duration = Duration::from_secs(30);
/// How often a held lease is renewed.
const RENEW_INTERVAL: Duration = Duration::from_secs(10);
/// How often the service looks for claimable workspaces, new requests and deletions. Nothing
/// notifies it, so this bounds how late it sees a change.
const POLL_INTERVAL: Duration = Duration::from_millis(100);

/// The workspace service's flags. They carry a `workspace-` prefix so every unit's flags fit in
/// one command.
#[derive(Debug, clap::Args)]
pub struct WorkspaceArgs {
    /// The prepared guest image directory that `qemu-image` writes.
    #[arg(long, env = "HAAS_WORKSPACE_IMAGE")]
    pub workspace_image: PathBuf,
    /// Where running VMs keep their disks and runtime files on this host.
    #[arg(long, env = "HAAS_WORKSPACE_ROOT")]
    pub workspace_root: PathBuf,
    #[arg(long, env = "HAAS_WORKSPACE_ACCELERATOR", value_enum, default_value_t = Accelerator::Kvm)]
    pub workspace_accelerator: Accelerator,
}

/// How a held workspace's lifecycle ended, when nothing failed.
enum End {
    /// The workspace was deleted: stop it and release it.
    Dead,
    /// Another holder may own it now: stop and write nothing more.
    LeaseLost,
}

/// Claims workspaces with work as they appear and serves each one on its own task. A task that
/// fails logs the failure, stops its VM and lets its lease expire.
///
/// # Errors
/// - The work root can't be created, or the database fails while claiming.
pub async fn run(shared: Shared, args: WorkspaceArgs) -> Result<()> {
    tokio::fs::create_dir_all(&args.workspace_root)
        .await
        .context("Create the workspace root")?;
    let args = Arc::new(args);
    let owner = format!("workspace-service-{}", Uuid::new_v4());
    loop {
        let Some(lease) = shared.database.claim_workspace(&owner, LEASE).await? else {
            sleep(POLL_INTERVAL).await;
            continue;
        };
        let shared = shared.clone();
        let args = args.clone();
        tokio::spawn(async move {
            let workspace = lease.workspace().id;
            if let Err(error) = serve(&shared, &args, lease).await {
                tracing::error!("Workspace {}: {error:#}", workspace.0);
            }
        });
    }
}

/// Holds one claimed workspace until it dies, its lease is lost, or something fails, renewing
/// the lease throughout. Whatever ends it, the VM is stopped and its host directory removed;
/// a dead workspace's lease is then released, keeping its latest save.
async fn serve(shared: &Shared, args: &WorkspaceArgs, lease: WorkspaceLease) -> Result<()> {
    let directory =
        args.workspace_root
            .join(format!("{}-{}", lease.workspace().id.0, Uuid::new_v4()));
    let mut vm = None;
    let ended = tokio::select! {
        ended = lifecycle(shared, args, &lease, &directory, &mut vm) => ended,
        lost = keep_renewed(&lease) => lost,
    };
    if let Err(error) = stop(vm, &directory).await {
        tracing::error!("Workspace {}: {error:#}", lease.workspace().id.0);
    }

    match ended? {
        End::Dead => lease.release().await,
        End::LeaseLost => Ok(()),
    }
}

/// Builds the workspace if it's new, then runs its requests until it dies. A VM it starts is
/// left in `vm` for the caller to stop.
///
/// # Errors
/// - A ready workspace: restoring from a save isn't implemented yet.
/// - The archive can't be downloaded, the VM fails to start, or a request fails to run.
async fn lifecycle(
    shared: &Shared,
    args: &WorkspaceArgs,
    lease: &WorkspaceLease,
    directory: &Path,
    vm: &mut Option<Qemu>,
) -> Result<End> {
    let workspace = lease.workspace();
    let vm = match workspace.state {
        WorkspaceState::Dead => return Ok(End::Dead),
        WorkspaceState::Ready => bail!("Restoring a ready workspace from its save isn't supported"),
        WorkspaceState::Requested => {
            let built = build(shared, args, workspace, directory, vm).await?;
            if !lease.mark_ready().await? {
                return Ok(End::LeaseLost);
            }
            built
        }
    };

    let mut runner = Runner::default();
    loop {
        let current = shared
            .database
            .workspace(workspace.id)
            .await?
            .context("The workspace row is gone")?;
        if current.state == WorkspaceState::Dead {
            return Ok(End::Dead);
        }

        let Some(event) = lease.next_event().await? else {
            sleep(POLL_INTERVAL).await;
            continue;
        };
        let result = answer(vm, &mut runner, &event).await?;
        let response = serde_json::to_value(Response::Workspace(result))?;
        if lease.respond(&event, &response, None).await?.is_none() {
            return Ok(End::LeaseLost);
        }
    }
}

/// Downloads the workspace's archive and starts its VM, waiting until the runner can use it.
///
/// # Errors
/// - The archive can't be downloaded or created, QEMU fails to start, or the guest never
///   answers SSH.
async fn build<'a>(
    shared: &Shared,
    args: &WorkspaceArgs,
    workspace: &WorkspaceRecord,
    directory: &Path,
    vm: &'a mut Option<Qemu>,
) -> Result<&'a Qemu> {
    let machine = directory.join("vm");
    tokio::fs::create_dir_all(&machine).await?;
    let archive = directory.join("archive.tar.gz");
    match &workspace.artifact_pointer {
        Some(pointer) => {
            shared
                .file_store
                .get_file(&ObjectKey::new(pointer.as_str())?, &archive)
                .await?
        }
        None => empty_archive(&archive).await?,
    }

    let image = Image::in_directory(&args.workspace_image);
    let config = Qemu::builder(&image.disk)
        .seed(&image.seed)
        .ssh(SshConfig {
            identity_file: Some(image.identity_file),
            ..SshConfig::default()
        })
        .accelerator(args.workspace_accelerator);
    let (started, _) = Qemu::spawn(config, &archive, &VmDirectory::new(machine)).await?;
    let vm = &*vm.insert(started);
    vm.wait_until_ready().await?;
    // Cloud-init can still be installing packages when SSH first accepts connections.
    while !vm.exec("command -v python3").await?.success() {
        sleep(Duration::from_secs(1)).await;
    }

    Ok(vm)
}

async fn empty_archive(path: &Path) -> Result<()> {
    let status = Command::new("tar")
        .arg("-czf")
        .arg(path)
        .args(["-T", "/dev/null"])
        .status()
        .await
        .context("Run tar")?;
    if !status.success() {
        bail!("tar failed to create an empty archive: {status}");
    }

    Ok(())
}

/// Runs one workspace request and returns its answer. A request the workspace can't carry out
/// is answered with an error.
///
/// # Errors
/// - The row isn't a workspace request, or the runner keeps failing over SSH; the VM is then
///   treated as gone.
async fn answer(vm: &Qemu, runner: &mut Runner, event: &WorkspaceEvent) -> Result<WorkspaceResult> {
    let mut data = event.data.clone();
    // The harness's own `native` key sits beside the request's fields.
    if let Some(fields) = data.as_object_mut() {
        fields.remove("native");
    }
    let Request::Workspace(request) = serde_json::from_value(data)? else {
        bail!(
            "Workspace event {} isn't a workspace request",
            event.sequence_index
        );
    };

    Ok(match request {
        WorkspaceRequest::Shell(shell) => {
            runner
                .shell(vm, event.sequence_index as u64, &shell)
                .await?
        }
        WorkspaceRequest::WriteStdin(write) => {
            runner.write_stdin(vm, event.sequence_index, &write).await?
        }
        WorkspaceRequest::Metadata => WorkspaceResult::Error(
            "Workspace metadata needs the thread's model, which isn't recorded yet".into(),
        ),
        WorkspaceRequest::Checkpoint { .. } => {
            WorkspaceResult::Error("Checkpoints aren't supported yet".into())
        }
    })
}

/// Renews the lease until it's lost.
///
/// # Errors
/// - The database fails.
async fn keep_renewed(lease: &WorkspaceLease) -> Result<End> {
    loop {
        sleep(RENEW_INTERVAL).await;
        if !lease.renew(LEASE).await? {
            return Ok(End::LeaseLost);
        }
    }
}

/// Stops the VM, if one started, and removes the workspace's host directory.
///
/// # Errors
/// - Killing the VM fails; the directory is still removed.
/// - Removing the directory fails; its error is returned instead of a kill failure.
async fn stop(vm: Option<Qemu>, directory: &Path) -> Result<()> {
    let killed = match vm {
        Some(vm) => vm.kill().await,
        None => Ok(()),
    };

    match tokio::fs::remove_dir_all(directory).await {
        Err(error) if error.kind() == ErrorKind::NotFound => {}
        removed => removed.context("Remove the workspace directory")?,
    }

    killed
}
