//! The workspace service: claims workspaces, builds or restores each one's VM, runs its
//! workspace requests in order, saving the VM to the file store after every request that asks
//! for a checkpoint, and takes a final save once it's deleted. It meets the other units only through the database
//! and the file store, and drives the QEMU backend directly. Start at [`run`]; [`save`]
//! names a save's objects and [`runner`] executes tools inside the guest.

mod runner;
mod save;

use std::{
    io::ErrorKind,
    path::{Path, PathBuf},
    sync::Arc,
    time::Instant,
};

use anyhow::{Context, Result, bail};
use bytes::Bytes;
use tokio::{process::Command, time::sleep};
use uuid::Uuid;

use self::{
    runner::{Runner, quote},
    save::Save,
};

use crate::{
    database::{WorkspaceEvent, WorkspaceLease, WorkspaceState},
    file_store::{FileStore, ObjectKey},
    harness::contract::{Request, Response},
    service::Shared,
    timing::{
        COMMAND_POLL_INTERVAL, GUEST_SETUP_POLL_INTERVAL, POLL_INTERVAL, WORKSPACE_LEASE,
        WORKSPACE_RENEW_INTERVAL, WORKSPACE_SETUP_LIMIT,
    },
    tools::{WorkspaceMetadata, WorkspaceRequest, WorkspaceResult, WorkspaceTool},
    vm::{
        GUEST_WORKSPACE,
        qemu::{Accelerator, CheckpointKind, Image, Qemu, SshConfig},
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
}

/// How a held workspace's lifecycle ended, when nothing failed.
enum End {
    /// The workspace was deleted and its final save committed: stop it and release it.
    Dead,
    /// Another holder may own it now: stop and write nothing more.
    LeaseLost,
}

/// Claims workspaces with work as they appear and serves each one on its own task. A task that
/// fails logs the failure, stops its VM and lets its lease expire, so the next holder
/// restores the latest save.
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
        let Some(lease) = shared
            .database
            .claim_workspace(&owner, WORKSPACE_LEASE)
            .await?
        else {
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
/// the lease throughout. Whatever ends it, the VM is stopped. A dead workspace's host
/// directory is then removed and its lease released; otherwise the directory keeps the
/// latest save's files for a later restore on this host.
async fn serve(shared: &Shared, args: &WorkspaceArgs, lease: WorkspaceLease) -> Result<()> {
    let mut holder = Holder {
        shared,
        lease: &lease,
        directory: args.workspace_root.join(lease.workspace().id.0.to_string()),
        generation: 0,
    };
    let mut vm = None;
    let ended = tokio::select! {
        ended = holder.lifecycle(args, &mut vm) => ended,
        lost = keep_renewed(&lease) => lost,
    };
    if let Some(vm) = vm
        && let Err(error) = vm.kill().await
    {
        tracing::error!("Workspace {}: {error:#}", lease.workspace().id.0);
    }

    match ended? {
        End::Dead => {
            let removed = remove_directory(&holder.directory).await;
            lease.release().await?;

            removed
        }
        End::LeaseLost => Ok(()),
    }
}

/// One claimed workspace: the lease, the host directory mirroring its objects, and how many
/// saves this claim has taken.
struct Holder<'a> {
    shared: &'a Shared,
    lease: &'a WorkspaceLease,
    directory: PathBuf,
    generation: u64,
}

impl Holder<'_> {
    /// Builds or restores the workspace's VM, then runs its requests until it dies. A VM it
    /// starts is left in `vm` for the caller to stop. A restore first rolls back every answer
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
    async fn lifecycle(&mut self, args: &WorkspaceArgs, vm: &mut Option<Qemu>) -> Result<End> {
        let workspace = self.lease.workspace();
        let (vm, mut runner, mut latest) = match workspace.state {
            WorkspaceState::Dead => {
                let latest = match &workspace.checkpoint_pointer {
                    Some(pointer) => Some(self.fetch(pointer).await?),
                    None => None,
                };
                self.delete_unreferenced(latest.as_ref()).await?;

                return Ok(End::Dead);
            }
            WorkspaceState::Requested => {
                let built = self.build(args, vm).await?;
                let runner = Runner::default();
                let save = self
                    .save(&built, &runner, None, CheckpointKind::Persist)
                    .await?;
                if !self
                    .lease
                    .mark_ready(self.key(&save.manifest())?.as_str())
                    .await?
                {
                    return Ok(End::LeaseLost);
                }

                (built, runner, save)
            }
            WorkspaceState::Ready => {
                let pointer = workspace
                    .checkpoint_pointer
                    .as_deref()
                    .expect("A ready workspace has a save");
                let save = self.fetch(pointer).await?;
                if !self.lease.rollback().await? {
                    return Ok(End::LeaseLost);
                }
                let restored = self.restore(&save, vm).await?;

                (restored, save.sessions.clone(), save)
            }
        };

        let mut polled: Option<Instant> = None;
        loop {
            let current = self
                .shared
                .database
                .workspace(workspace.id)
                .await?
                .expect("The workspace row is never deleted");
            if current.state == WorkspaceState::Dead {
                return self.die(&vm, &runner, &latest).await;
            }

            // The first poll also starts the runner's clock after a build or restore.
            if polled.is_none_or(|polled| polled.elapsed() >= COMMAND_POLL_INTERVAL) {
                runner.poll(&vm).await?;
                polled = Some(Instant::now());
            }
            let Some(event) = self.lease.next_event().await? else {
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
                self.shared.file_store.as_ref(),
                platform,
                event.sequence_index,
                event.thread_id.0,
                request.tool,
            )
            .await?;
            let command_time = runner.command_time(event.thread_id.0);
            let save = if checkpoint {
                Some(
                    self.save(&vm, &runner, Some(&latest), CheckpointKind::Persist)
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
                .map(|save| self.key(&save.manifest()))
                .transpose()?;
            let responded = self
                .lease
                .respond(
                    &event,
                    &response,
                    None,
                    pointer.as_ref().map(ObjectKey::as_str),
                )
                .await?;
            if responded.is_none() {
                return Ok(End::LeaseLost);
            }
            if let Some(save) = save {
                self.delete_replaced(&latest, &save).await?;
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
    async fn build(&self, args: &WorkspaceArgs, vm: &mut Option<Qemu>) -> Result<Qemu> {
        // Whatever an earlier holder left here belongs to no save.
        remove_directory(&self.directory).await?;
        tokio::fs::create_dir_all(&self.directory).await?;
        let archive = self.directory.join("archive.tar.gz");
        match &self.lease.workspace().artifact_pointer {
            Some(pointer) => {
                self.shared
                    .file_store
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
            .spawn(&archive, &self.directory, self.lease.token(), None)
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
    async fn restore(&self, save: &Save, vm: &mut Option<Qemu>) -> Result<Qemu> {
        for file in save.files() {
            let local = self.local(&file);
            if tokio::fs::try_exists(&local).await? {
                continue;
            }

            let parent = local
                .parent()
                .context("A save's files sit in directories")?;
            tokio::fs::create_dir_all(parent).await?;
            self.shared
                .file_store
                .get_file(&self.key(&file)?, &local)
                .await?;
        }

        let restored = Qemu::restore(
            save.vm.clone(),
            &self.directory,
            &self.local(&save.memory()),
            self.lease.token(),
            None,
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
    async fn die(&mut self, vm: &Qemu, runner: &Runner, latest: &Save) -> Result<End> {
        let save = self
            .save(vm, runner, Some(latest), CheckpointKind::Hibernate)
            .await?;
        if !self
            .lease
            .set_checkpoint(self.key(&save.manifest())?.as_str())
            .await?
        {
            return Ok(End::LeaseLost);
        }
        self.delete_unreferenced(Some(&save)).await?;

        Ok(End::Dead)
    }

    /// Saves the VM with the runner's sessions and uploads what `previous` didn't already
    /// store. A `Persist` save leaves the VM running; a `Hibernate` one leaves it stopped. The
    /// save isn't committed until the database points at it.
    ///
    /// # Errors
    /// - The VM fails to save or the file store fails; uploaded objects are then garbage.
    async fn save(
        &mut self,
        vm: &Qemu,
        runner: &Runner,
        previous: Option<&Save>,
        kind: CheckpointKind,
    ) -> Result<Save> {
        let directory = self.next_save().await?;
        let memory = self.local(&Save::memory_in(&directory));
        let manifest = match kind {
            CheckpointKind::Persist => vm.persist(&memory).await?,
            CheckpointKind::Hibernate => vm.hibernate(&memory).await?,
        };
        let save = Save {
            directory,
            vm: manifest,
            sessions: runner.clone(),
        };
        self.upload(&save, previous).await?;

        Ok(save)
    }

    /// Creates the host directory for this claim's next save and returns its path.
    async fn next_save(&mut self) -> Result<String> {
        self.generation += 1;
        let directory = Save::directory(self.lease.token(), self.generation);
        tokio::fs::create_dir_all(self.local(&directory)).await?;

        Ok(directory)
    }

    /// Uploads `save`'s files that `previous` didn't already store, then its manifest.
    ///
    /// # Errors
    /// - The file store fails; the save isn't committed, so its uploads are only garbage.
    async fn upload(&self, save: &Save, previous: Option<&Save>) -> Result<()> {
        let store = &self.shared.file_store;
        for file in save.uploads(previous) {
            store
                .put_file(&self.key(&file)?, &self.local(&file))
                .await?;
        }

        store
            .put_bytes(
                &self.key(&save.manifest())?,
                Bytes::from(serde_json::to_vec(save)?),
            )
            .await
    }

    /// Deletes the objects of `previous` that the newly committed `latest` doesn't use, and
    /// its memory image on this host. Disk files the VM no longer uses are removed by its
    /// next save.
    async fn delete_replaced(&self, previous: &Save, latest: &Save) -> Result<()> {
        for object in latest.replaces(previous) {
            self.shared.file_store.delete(&self.key(&object)?).await?;
        }

        remove_directory(&self.local(&previous.directory)).await
    }

    /// Deletes every object of the workspace the `latest` save doesn't use, including any an
    /// earlier holder uploaded but never committed.
    async fn delete_unreferenced(&self, latest: Option<&Save>) -> Result<()> {
        let prefix = self.prefix();
        let listed = self
            .shared
            .file_store
            .list(&ObjectKey::new(prefix.as_str())?)
            .await?;
        for key in Save::unreferenced(latest, &prefix, &listed) {
            self.shared.file_store.delete(key).await?;
        }

        Ok(())
    }

    /// Reads the save `pointer` names.
    async fn fetch(&self, pointer: &str) -> Result<Save> {
        let bytes = self
            .shared
            .file_store
            .get_bytes(&ObjectKey::new(pointer)?)
            .await?;

        serde_json::from_slice(&bytes).context("Read the workspace's save manifest")
    }

    fn prefix(&self) -> String {
        format!("workspaces/{}", self.lease.workspace().id.0)
    }

    fn key(&self, relative: &str) -> Result<ObjectKey> {
        ObjectKey::new(format!("{}/{relative}", self.prefix()))
    }

    fn local(&self, relative: &str) -> PathBuf {
        self.directory.join(relative)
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
            Runner::read_file(vm, file_store, GUEST_WORKSPACE, &path).await?
        }
        WorkspaceTool::WriteFile { path, key } => {
            Runner::write_file(vm, file_store, GUEST_WORKSPACE, &path, &key).await?
        }
        WorkspaceTool::Snapshot { include, exclude } => {
            Runner::snapshot(vm, file_store, GUEST_WORKSPACE, &include, &exclude).await?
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
