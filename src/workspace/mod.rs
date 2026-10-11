//! The workspace service: claims workspaces, builds or restores each one's VM, runs its
//! workspace requests in order, saving the VM to the file store after every request that asks
//! for a checkpoint, hibernates and releases a workspace left idle, and takes a final save once
//! it's deleted. It meets the other units only through the database
//! and the file store, and drives the QEMU backend directly. Start at [`run`]; [`save`]
//! names a save's objects and moves them, [`runner`] runs commands inside the guest, and
//! [`files`] copies files in and out of it.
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
//!         WS->>VM: persist: pause, snapshot the disks, save memory, resume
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
//!             WS->>VM: persist
//!             WS->>FS: upload the new files, then the manifest
//!         end
//!         WS->>DB: write the response, moving checkpoint_through in the same transaction
//!         WS->>FS: delete the replaced save's unused objects
//!     end
//!     WS->>VM: hibernate: sync, freeze, save memory, flatten the disks
//!     WS->>FS: upload the final save
//!     WS->>DB: point the checkpoint at it and release the lease
//! ```

mod files;
mod runner;
mod save;

use std::{
    io::ErrorKind,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail};
use tokio::{process::Command, time::sleep};
use uuid::Uuid;

use self::{
    runner::{Runner, quote},
    save::{Save, Saves},
};

use crate::{
    database::{Database, WorkspaceEvent, WorkspaceLease, WorkspaceState},
    file_store::{FileStore, ObjectKey},
    harness::contract::{Request, Response},
    network::NetworkManager,
    timing::{
        GUEST_SETUP_POLL_INTERVAL, POLL_INTERVAL, WORKSPACE_LEASE, WORKSPACE_RENEW_INTERVAL,
        WORKSPACE_SETUP_LIMIT,
    },
    tools::{WorkspaceMetadata, WorkspaceRequest, WorkspaceResult, WorkspaceTool},
    vm::{
        GUEST_WORKSPACE, Usage,
        qemu::{Accelerator, CheckpointKind, Image, Manifest, Qemu, SshConfig},
    },
};

/// The workspace service's flags. They carry a `workspace-` prefix so every unit's flags fit in
/// one command.
#[derive(Debug, clap::Args)]
pub struct WorkspaceArgs {
    /// The prepared guest image directory that `qemu-image` writes.
    #[arg(long, env = "HAAS_WORKSPACE_IMAGE")]
    workspace_image: PathBuf,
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
}

/// How a held workspace's lifecycle ended, when nothing failed.
enum End {
    /// The workspace was deleted and its final save committed: stop it, remove its host
    /// directory and mark it deleted.
    Dead,
    /// The workspace went idle and the hibernation with this manifest is committed: stop it,
    /// keep its save's files on this host for a later restore and release it.
    Hibernated(Box<Manifest>),
    /// Another holder may own it now: stop and write nothing more.
    LeaseLost,
}

/// Claims workspaces with work as they appear and serves each one on its own task. A task that
/// fails logs the failure, stops its VM and lets its lease expire, so the next holder
/// restores the latest save.
///
/// # Errors
/// - The work root can't be created, or the database fails while claiming.
pub async fn run(
    database: Database,
    file_store: Arc<dyn FileStore>,
    network: NetworkManager,
    args: WorkspaceArgs,
) -> Result<()> {
    tokio::fs::create_dir_all(&args.workspace_root)
        .await
        .context("Create the workspace root")?;
    let args = Arc::new(args);
    let owner = format!("workspace-service-{}", Uuid::new_v4());
    loop {
        let Some(lease) = database.claim_workspace(&owner, WORKSPACE_LEASE).await? else {
            sleep(POLL_INTERVAL).await;
            continue;
        };
        let database = database.clone();
        let file_store = file_store.clone();
        let network = network.clone();
        let args = args.clone();
        tokio::spawn(async move {
            let workspace = lease.workspace().id;
            if let Err(error) = serve(&database, file_store.as_ref(), &network, &args, lease).await
            {
                tracing::error!("Workspace {}: {error:#}", workspace.0);
            }
        });
    }
}

/// Holds one claimed workspace until it dies, hibernates, its lease is lost, or something
/// fails, renewing the lease throughout. Whatever ends it, the VM is stopped. A dead
/// workspace's host directory is then removed and it is marked deleted, which releases it; if
/// the removal fails, the lease expires and the next holder cleans up again; a hibernated one's keeps
/// only its save's files and its lease is released; otherwise the directory keeps the latest
/// save's files for a later restore on this host.
async fn serve(
    database: &Database,
    file_store: &dyn FileStore,
    network: &NetworkManager,
    args: &WorkspaceArgs,
    lease: WorkspaceLease,
) -> Result<()> {
    let mut holder = Holder {
        lease: &lease,
        saves: Saves::new(
            lease.workspace().id,
            args.workspace_root.join(lease.workspace().id.0.to_string()),
        ),
        generation: 0,
    };
    let mut vm = None;
    let ended = tokio::select! {
        ended = holder.lifecycle(database, file_store, network, args, &mut vm) => ended,
        lost = keep_renewed(&lease) => lost,
    };
    if let Some(vm) = vm
        && let Err(error) = vm.kill().await
    {
        tracing::error!("Workspace {}: {error:#}", lease.workspace().id.0);
    }

    match ended? {
        End::Dead => {
            remove_directory(holder.saves.directory()).await?;

            lease.mark_deleted().await
        }
        End::Hibernated(manifest) => {
            let removed = manifest.remove_unused_disks(holder.saves.directory()).await;
            lease.release().await?;

            removed
        }
        End::LeaseLost => Ok(()),
    }
}

/// One claimed workspace: the lease, where its saves live, and how many saves this claim has
/// taken.
struct Holder<'a> {
    lease: &'a WorkspaceLease,
    saves: Saves,
    generation: u64,
}

impl Holder<'_> {
    /// Builds or restores the workspace's VM, then runs its requests until it dies or stays idle
    /// past the idle timeout with no command running. A VM it starts is left in `vm` for the
    /// caller to stop. A restore first rolls back every answer
    /// the save doesn't hold, since the VM no longer has its effects.
    ///
    /// # Assumptions
    /// - A ready workspace has a `checkpoint_pointer`: `mark_ready` sets both together, and
    ///   nothing clears it.
    /// - The workspace's row is never deleted.
    ///
    /// # Errors
    /// - The archive or a save can't be downloaded, the VM fails to start or save, a request
    ///   fails to run, or the database or file store fails.
    async fn lifecycle(
        &mut self,
        database: &Database,
        file_store: &dyn FileStore,
        network: &NetworkManager,
        args: &WorkspaceArgs,
        vm: &mut Option<Qemu>,
    ) -> Result<End> {
        let workspace = self.lease.workspace();
        // What the VM's earlier QEMU processes used, before the one now running.
        let (vm, mut runner, before, mut latest) = match workspace.state {
            WorkspaceState::Dead => {
                let latest = match &workspace.checkpoint_pointer {
                    Some(pointer) => Some(self.saves.fetch(file_store, pointer).await?),
                    None => None,
                };
                self.saves
                    .delete_unreferenced(file_store, latest.as_ref())
                    .await?;

                return Ok(End::Dead);
            }
            WorkspaceState::Deleted => unreachable!("A deleted workspace is never claimed"),
            WorkspaceState::Requested => {
                let built = self.build(file_store, network, args, vm).await?;
                let runner = Runner::default();
                let before = Usage::default();
                let save = self
                    .save(
                        file_store,
                        &built,
                        &runner,
                        before,
                        None,
                        CheckpointKind::Persist,
                    )
                    .await?;
                if !self
                    .lease
                    .mark_ready(self.saves.key(&save.manifest())?.as_str(), &save.usage)
                    .await?
                {
                    return Ok(End::LeaseLost);
                }

                (built, runner, before, save)
            }
            WorkspaceState::Ready => {
                let pointer = workspace
                    .checkpoint_pointer
                    .as_deref()
                    .expect("A ready workspace has a save");
                let save = self.saves.fetch(file_store, pointer).await?;
                if !self.lease.rollback(&save.usage).await? {
                    return Ok(End::LeaseLost);
                }
                let restored = self.restore(file_store, network, &save, vm).await?;

                (restored, save.sessions.clone(), save.usage, save)
            }
        };

        let idle_timeout = Duration::from_secs(args.workspace_idle_timeout_secs);
        let mut idle_since = Instant::now();
        loop {
            let current = database
                .workspace(workspace.id)
                .await?
                .expect("The workspace row is never deleted");
            if current.state == WorkspaceState::Dead {
                return self.die(file_store, &vm, &runner, before, &latest).await;
            }

            let Some(event) = self.lease.next_event().await? else {
                if idle_since.elapsed() >= idle_timeout {
                    if !runner.running(&vm).await? {
                        return self.rest(file_store, &vm, &runner, before, &latest).await;
                    }
                    // A running command keeps the workspace awake for another timeout.
                    idle_since = Instant::now();
                }
                sleep(POLL_INTERVAL).await;
                continue;
            };
            let request = parse(&event)?;
            let checkpoint = request.checkpoint
                || request.tool == WorkspaceTool::Checkpoint
                || workspace.consistency.workspace;
            let platform = latest.vm.platform();
            let result = answer(
                &vm,
                &mut runner,
                file_store,
                platform,
                event.sequence_index,
                event.thread_id.0,
                request.tool,
            )
            .await?;
            let command_time = runner.command_time(&vm, event.thread_id.0).await?;
            let vm_usage = before.then(vm.usage().await?);
            let save = if checkpoint {
                Some(
                    self.save(
                        file_store,
                        &vm,
                        &runner,
                        before,
                        Some(&latest),
                        CheckpointKind::Persist,
                    )
                    .await?,
                )
            } else {
                None
            };

            let response = serde_json::to_value(Response::Workspace {
                result,
                command_time,
            })?;
            let pointer = save
                .as_ref()
                .map(|save| self.saves.key(&save.manifest()))
                .transpose()?;
            let responded = self
                .lease
                .respond(
                    &event,
                    &response,
                    None,
                    pointer.as_ref().map(ObjectKey::as_str),
                    &vm_usage,
                )
                .await?;
            if responded.is_none() {
                return Ok(End::LeaseLost);
            }
            idle_since = Instant::now();
            if let Some(save) = save {
                self.saves
                    .delete_replaced(file_store, &latest, &save)
                    .await?;
                latest = save;
            }
        }
    }

    /// Downloads the workspace's archive into a fresh host directory and starts its VM,
    /// waiting until the runner can use it, then runs the workspace's setup script as root in
    /// the workspace directory, which by then holds the archive's files.
    ///
    /// # Errors
    /// - The archive can't be downloaded or created, QEMU fails to start, or the guest never
    ///   answers SSH.
    /// - The setup script exits non-zero or outlives its limit. The workspace stays requested,
    ///   so the next holder builds it again.
    async fn build(
        &self,
        file_store: &dyn FileStore,
        network: &NetworkManager,
        args: &WorkspaceArgs,
        vm: &mut Option<Qemu>,
    ) -> Result<Qemu> {
        // Whatever an earlier holder left here belongs to no save.
        let directory = self.saves.directory();
        remove_directory(directory).await?;
        tokio::fs::create_dir_all(directory).await?;
        let archive = directory.join("archive.tar.gz");
        match &self.lease.workspace().artifact_pointer {
            Some(pointer) => {
                file_store
                    .get_file(&ObjectKey::new(pointer.as_str())?, &archive)
                    .await?
            }
            None => empty_archive(&archive).await?,
        }

        let image = Image::in_directory(&args.workspace_image);
        let started = Qemu::builder(&image.disk)
            .seed(&image.seed)
            .ssh(SshConfig {
                identity_file: Some(image.identity_file),
                ..SshConfig::default()
            })
            .accelerator(args.workspace_accelerator)
            .spawn(&archive, directory, self.lease.token(), network.attach())
            .await?;
        let started = vm.insert(started).clone();
        tokio::fs::remove_file(&archive).await?;
        started.wait_until_ready().await?;
        // Cloud-init can still be installing packages when SSH first accepts connections.
        while !started.exec("command -v python3").await?.success() {
            sleep(GUEST_SETUP_POLL_INTERVAL).await;
        }

        if let Some(setup) = &self.lease.workspace().setup {
            // Cloud-init can still hold the package database after `python3` appears.
            let command = format!(
                "cloud-init status --wait >/dev/null; cd {GUEST_WORKSPACE} && doas sh -c {}",
                quote(setup)
            );
            let output = started
                .exec_with_input(&command, &[], Some(WORKSPACE_SETUP_LIMIT))
                .await?;
            if !output.success() {
                bail!(
                    "The workspace's setup exited with {}:\n{}{}",
                    output.exit_code,
                    output.stdout,
                    output.stderr
                );
            }
        }

        Ok(started)
    }

    /// Starts the VM from `save`, downloading only the files the host directory lacks.
    ///
    /// # Errors
    /// - A download fails, or the VM fails to restore or answer SSH.
    async fn restore(
        &self,
        file_store: &dyn FileStore,
        network: &NetworkManager,
        save: &Save,
        vm: &mut Option<Qemu>,
    ) -> Result<Qemu> {
        self.saves.download(file_store, save).await?;
        let restored = Qemu::restore(
            save.vm.clone(),
            self.saves.directory(),
            self.lease.token(),
            network.attach(),
        )
        .await?;
        let restored = vm.insert(restored).clone();
        restored.wait_until_ready().await?;

        Ok(restored)
    }

    /// Takes the final save of a deleted workspace, a hibernation, points the workspace at
    /// it and deletes every other object of the workspace. The VM is left stopped.
    ///
    /// # Errors
    /// - The hibernation, an upload, the database or a deletion fails.
    async fn die(
        &mut self,
        file_store: &dyn FileStore,
        vm: &Qemu,
        runner: &Runner,
        before: Usage,
        latest: &Save,
    ) -> Result<End> {
        let Some(save) = self
            .hibernate(file_store, vm, runner, before, latest)
            .await?
        else {
            return Ok(End::LeaseLost);
        };
        self.saves
            .delete_unreferenced(file_store, Some(&save))
            .await?;

        Ok(End::Dead)
    }

    /// Hibernates an idle workspace, points it at the save and deletes the objects the save
    /// replaces. The VM is left stopped.
    ///
    /// # Errors
    /// - The hibernation, an upload, the database or a deletion fails.
    async fn rest(
        &mut self,
        file_store: &dyn FileStore,
        vm: &Qemu,
        runner: &Runner,
        before: Usage,
        latest: &Save,
    ) -> Result<End> {
        let Some(save) = self
            .hibernate(file_store, vm, runner, before, latest)
            .await?
        else {
            return Ok(End::LeaseLost);
        };
        self.saves
            .delete_replaced(file_store, latest, &save)
            .await?;

        Ok(End::Hibernated(Box::new(save.vm)))
    }

    /// Hibernates the VM and commits the save as the workspace's checkpoint, returning it, or
    /// `None` when the lease is lost first. The VM is left stopped.
    ///
    /// # Errors
    /// - The hibernation, an upload or the database fails.
    async fn hibernate(
        &mut self,
        file_store: &dyn FileStore,
        vm: &Qemu,
        runner: &Runner,
        before: Usage,
        latest: &Save,
    ) -> Result<Option<Save>> {
        let save = self
            .save(
                file_store,
                vm,
                runner,
                before,
                Some(latest),
                CheckpointKind::Hibernate,
            )
            .await?;
        let committed = self
            .lease
            .set_checkpoint(self.saves.key(&save.manifest())?.as_str(), &save.usage)
            .await?;

        Ok(committed.then_some(save))
    }

    /// Saves the VM with the runner's sessions and its usage, `before` plus what the running
    /// QEMU process used, and uploads what `previous` didn't already store. A `Persist` save
    /// leaves the VM running; a `Hibernate` one leaves it stopped. The save isn't committed
    /// until the database points at it.
    ///
    /// # Errors
    /// - The VM's usage can't be read, the VM fails to save or the file store fails; uploaded
    ///   objects are then garbage.
    async fn save(
        &mut self,
        file_store: &dyn FileStore,
        vm: &Qemu,
        runner: &Runner,
        before: Usage,
        previous: Option<&Save>,
        kind: CheckpointKind,
    ) -> Result<Save> {
        let usage = before.then(vm.usage().await?);
        self.generation += 1;
        let directory = Save::directory(self.lease.token(), self.generation);
        let manifest = match kind {
            CheckpointKind::Persist => vm.persist(&directory).await?,
            CheckpointKind::Hibernate => vm.hibernate(&directory).await?,
        };
        let save = Save {
            directory,
            vm: manifest,
            sessions: runner.clone(),
            usage,
        };
        self.saves.upload(file_store, &save, previous).await?;

        Ok(save)
    }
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

/// Reads a workspace request from its event.
///
/// # Errors
/// - The row isn't a workspace request.
fn parse(event: &WorkspaceEvent) -> Result<WorkspaceRequest> {
    let (Request::Workspace(request), _) = Request::from_stored(event.data.clone())? else {
        bail!(
            "Workspace event {} isn't a workspace request",
            event.sequence_index
        );
    };

    Ok(request)
}

/// Runs the workspace request at `sequence_index`, sent by `thread`, and returns its answer. A
/// request the workspace can't carry out is answered with an error.
///
/// # Errors
/// - The runner keeps failing over SSH; the VM is then treated as gone.
/// - The file store fails to take or give a file.
async fn answer(
    vm: &Qemu,
    runner: &mut Runner,
    file_store: &dyn FileStore,
    platform: &str,
    sequence_index: i64,
    thread: i64,
    tool: WorkspaceTool,
) -> Result<WorkspaceResult> {
    Ok(match tool {
        WorkspaceTool::Shell(shell) => {
            runner
                .shell(vm, sequence_index as u64, thread, &shell)
                .await?
        }
        WorkspaceTool::WriteStdin(write) => runner.write_stdin(vm, sequence_index, &write).await?,
        WorkspaceTool::ReadFile { path } => {
            files::read_file(vm, file_store, GUEST_WORKSPACE, &path).await?
        }
        WorkspaceTool::WriteFile { path, key } => {
            files::write_file(vm, file_store, GUEST_WORKSPACE, &path, &key).await?
        }
        WorkspaceTool::Snapshot { include, exclude } => {
            files::snapshot(vm, file_store, GUEST_WORKSPACE, &include, &exclude).await?
        }
        WorkspaceTool::Checkpoint => WorkspaceResult::Checkpoint,
        WorkspaceTool::Clock => WorkspaceResult::Clock(vm.time().await?.into()),
        WorkspaceTool::Metadata => WorkspaceResult::Metadata(WorkspaceMetadata {
            directory: GUEST_WORKSPACE.into(),
            git_root: Runner::git_root(vm, GUEST_WORKSPACE).await?,
            platform: platform.into(),
        }),
    })
}

/// Renews the lease until it's lost.
///
/// # Errors
/// - The database fails.
async fn keep_renewed(lease: &WorkspaceLease) -> Result<End> {
    loop {
        sleep(WORKSPACE_RENEW_INTERVAL).await;
        if !lease.renew(WORKSPACE_LEASE).await? {
            return Ok(End::LeaseLost);
        }
    }
}

async fn remove_directory(path: &Path) -> Result<()> {
    match tokio::fs::remove_dir_all(path).await {
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        removed => removed.with_context(|| format!("Remove {}", path.display())),
    }
}
