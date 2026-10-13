//! One claimed workspace: building or restoring its VM, answering its requests in order, from
//! the running VM or from a hibernation's disk, and the saves in between. Start at
//! [`Holder::lifecycle`]; [`Residency`] says where the VM is.

use std::{
    path::Path,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail};
use serde_json::Value;
use tokio::{process::Command, time::sleep};
use tracing::instrument;

use super::{
    WorkspaceArgs, files,
    offline::{self, Pending},
    remove_directory,
    runner::{Runner, quote},
    save::{Save, Saves},
};
use crate::{
    database::{Database, SequenceIndex, WorkspaceEvent, WorkspaceLease, WorkspaceState},
    file_store::{FileStore, ObjectKey},
    harness::contract::{Request, Response},
    network::NetworkManager,
    timing::{GUEST_SETUP_POLL_INTERVAL, POLL_INTERVAL, WORKSPACE_SETUP_LIMIT},
    tools::{WorkspaceMetadata, WorkspaceRequest, WorkspaceResult, WorkspaceTool},
    vm::{
        GUEST_WORKSPACE, Usage,
        qemu::{CheckpointKind, Image, Manifest, Qemu},
    },
};

/// Why a running workspace's VM is in its holder's slot.
const RUNNING: &str = "A running workspace's VM is in its holder's slot";

/// How a held workspace's lifecycle ended, when nothing failed.
pub(super) enum End {
    /// The workspace was deleted and its final save committed: stop it, remove its host
    /// directory and mark it deleted.
    Dead,
    /// The workspace is hibernated with this manifest committed and nothing left to answer:
    /// keep its save's files on this host for a later restore and release it.
    Hibernated(Box<Manifest>),
    /// Another holder may own it now: stop and write nothing more.
    LeaseLost,
}

/// Where a held workspace's VM is.
enum Residency {
    /// The VM runs, in the holder's slot.
    Running {
        /// The guest's command sessions and each thread's command time.
        runner: Runner,
        /// What the VM's earlier QEMU processes used, before the one now running.
        before: Usage,
        /// The newest save, which the next one replaces.
        latest: Save,
    },
    /// The VM is hibernated in `save`. Requests are answered from its disk, and the writes
    /// answered that way are `pending` until a restore replays them.
    Hibernated { save: Save, pending: Pending },
}

/// One claimed workspace: the lease, where its saves live, how many saves this claim has
/// taken, the last request its VM holds the effects of, and the VM while it runs, for whoever
/// ends the claim to kill.
pub(super) struct Holder<'a> {
    lease: &'a WorkspaceLease,
    pub(super) saves: Saves,
    generation: u64,
    through: SequenceIndex,
    pub(super) vm: Option<Qemu>,
}

impl<'a> Holder<'a> {
    pub(super) fn new(lease: &'a WorkspaceLease, saves: Saves) -> Self {
        Self {
            lease,
            saves,
            generation: 0,
            through: SequenceIndex(0),
            vm: None,
        }
    }

    /// Builds the workspace's VM, or takes up its save, then answers its requests in order
    /// until it dies, or until it stays idle: past the idle timeout with no command running
    /// when it runs, or as soon as nothing is left to answer when it is hibernated. A restore
    /// first rolls back every answer the checkpoint doesn't hold, since the VM no longer has
    /// its effects. A VM it starts stays in [`Holder::vm`] for the caller to kill.
    ///
    /// # Assumptions
    /// - A ready workspace has a `checkpoint_pointer`: `mark_ready` sets both together, and
    ///   nothing clears it.
    /// - The workspace's row is never deleted.
    ///
    /// # Errors
    /// - The archive or a save can't be downloaded, the VM fails to start or save, a request
    ///   fails to run, or the database or file store fails.
    pub(super) async fn lifecycle(
        &mut self,
        database: &Database,
        file_store: &dyn FileStore,
        network: &NetworkManager,
        args: &WorkspaceArgs,
    ) -> Result<End> {
        let workspace = self.lease.workspace();
        let mut residency = match workspace.state {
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
                self.build(file_store, network, args).await?;
                let runner = Runner::default();
                let before = Usage::default();
                let save = self
                    .save(file_store, &runner, before, None, CheckpointKind::Persist)
                    .await?;
                if !self
                    .lease
                    .mark_ready(self.saves.key(&save.manifest())?.as_str(), &save.usage)
                    .await?
                {
                    return Ok(End::LeaseLost);
                }

                Residency::Running {
                    runner,
                    before,
                    latest: save,
                }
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
                match save.vm.kind() {
                    CheckpointKind::Hibernate => self.hibernated(file_store, save).await?,
                    CheckpointKind::Persist => self.wake(file_store, network, save).await?,
                }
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
                // The final save is a hibernation, which needs the VM.
                if let Residency::Hibernated { save, .. } = residency {
                    residency = self.wake(file_store, network, save).await?;
                }
                let Residency::Running {
                    runner,
                    before,
                    latest,
                } = &residency
                else {
                    unreachable!("A woken workspace runs");
                };

                return self.die(file_store, runner, *before, latest).await;
            }

            let Some(event) = self.lease.next_event().await? else {
                match &mut residency {
                    Residency::Hibernated { save, .. } => {
                        return Ok(End::Hibernated(Box::new(save.vm.clone())));
                    }
                    Residency::Running {
                        runner,
                        before,
                        latest,
                    } => {
                        if idle_since.elapsed() >= idle_timeout {
                            let vm = self.vm.as_ref().expect(RUNNING);
                            if !runner.running(vm.guest()).await? {
                                return self.rest(file_store, runner, *before, latest).await;
                            }
                            // A running command keeps the workspace awake for another timeout.
                            idle_since = Instant::now();
                        }
                    }
                }
                sleep(POLL_INTERVAL).await;
                continue;
            };

            let responded = match &mut residency {
                Residency::Hibernated { save, pending } => {
                    let Some(responded) = self
                        .answer_offline(file_store, &event, save, pending)
                        .await?
                    else {
                        // The request needs the VM; it is answered once the VM runs.
                        let Residency::Hibernated { save, .. } = residency else {
                            unreachable!("The residency matched as hibernated");
                        };
                        residency = self.wake(file_store, network, save).await?;
                        continue;
                    };
                    responded
                }
                Residency::Running {
                    runner,
                    before,
                    latest,
                } => {
                    self.answer_running(file_store, &event, runner, *before, latest)
                        .await?
                }
            };
            if !responded {
                return Ok(End::LeaseLost);
            }
            idle_since = Instant::now();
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
        &mut self,
        file_store: &dyn FileStore,
        network: &NetworkManager,
        args: &WorkspaceArgs,
    ) -> Result<()> {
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
            .identity(image.identity_file)
            .accelerator(args.workspace_accelerator)
            .spawn(
                &archive,
                directory,
                self.lease.token(),
                network.attach(self.lease.workspace().network_policy.clone()),
            )
            .await?;
        let started = self.vm.insert(started);
        tokio::fs::remove_file(&archive).await?;
        started.wait_until_ready().await?;
        // Cloud-init can still be installing packages when SSH first accepts connections.
        while !started.guest().exec("command -v python3").await?.success() {
            sleep(GUEST_SETUP_POLL_INTERVAL).await;
        }

        if let Some(setup) = &self.lease.workspace().setup {
            // Cloud-init can still hold the package database after `python3` appears.
            let command = format!(
                "cloud-init status --wait >/dev/null; cd {GUEST_WORKSPACE} && doas sh -c {}",
                quote(setup)
            );
            let output = started
                .guest()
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

        Ok(())
    }

    /// Takes up `save`, a hibernation, without restoring its VM: downloads the files the host
    /// directory lacks and the writes answered from its disk since.
    ///
    /// # Errors
    /// - A download, the file store or the database fails.
    async fn hibernated(&self, file_store: &dyn FileStore, save: Save) -> Result<Residency> {
        self.saves.download(file_store, &save).await?;
        let mut pending = Pending::default();
        for (event, response) in self.lease.answered_after(save.through).await? {
            if let (WorkspaceTool::WriteFile { path, key }, WorkspaceResult::Written) =
                (parse(&event)?.tool, recorded(response))
            {
                let size = offline::object_size(file_store, &key).await?;
                pending.insert(&path, key, size);
            }
        }

        Ok(Residency::Hibernated { save, pending })
    }

    /// Restores the VM from `save`, downloading only the files the host directory lacks, then
    /// replays through it, in order, the writes answered from its disk after it, so the VM
    /// holds every answered request.
    ///
    /// # Assumptions
    /// - The rollback left only the answers the checkpoint holds, so every answer after `save`
    ///   was given from its disk.
    ///
    /// # Errors
    /// - A download fails, the VM fails to restore or answer SSH, a replayed write fails to
    ///   run, or the database or file store fails.
    async fn wake(
        &mut self,
        file_store: &dyn FileStore,
        network: &NetworkManager,
        save: Save,
    ) -> Result<Residency> {
        self.saves.download(file_store, &save).await?;
        let restored = Qemu::restore(
            save.vm.clone(),
            self.saves.directory(),
            self.lease.token(),
            network.attach(self.lease.workspace().network_policy.clone()),
        )
        .await?;
        let vm = self.vm.insert(restored);
        vm.wait_until_ready().await?;

        let mut through = save.through;
        for (event, response) in self.lease.answered_after(save.through).await? {
            through = event.sequence_index;
            match parse(&event)?.tool {
                WorkspaceTool::ReadFile { .. } => {}
                WorkspaceTool::WriteFile { path, key } => {
                    let replayed =
                        files::write_file(vm.guest(), file_store, GUEST_WORKSPACE, &path, &key)
                            .await?;
                    assert_eq!(
                        replayed,
                        recorded(response),
                        "Replaying workspace request {} must reach the answer given offline",
                        event.sequence_index.0
                    );
                }
                other => unreachable!("Only file reads and writes are answered offline: {other:?}"),
            }
        }
        self.through = through;

        Ok(Residency::Running {
            runner: save.sessions.clone(),
            before: save.usage,
            latest: save,
        })
    }

    /// Answers `event` from the disk of `save`, a hibernation, and the `pending` writes, without
    /// restoring the VM. The answer moves the checkpoint past its request without a new save,
    /// so a later restore replays it instead of rolling it back. Returns whether the answer was
    /// recorded before the lease was lost, or `None` when the request needs the VM.
    ///
    /// # Errors
    /// - `debugfs`, the file store or the database fails.
    async fn answer_offline(
        &self,
        file_store: &dyn FileStore,
        event: &WorkspaceEvent,
        save: &Save,
        pending: &mut Pending,
    ) -> Result<Option<bool>> {
        let disk = save.vm.offline_disk(self.saves.directory());
        let tool = parse(event)?.tool;
        let Some(result) = offline::answer(&disk, file_store, pending, &tool).await? else {
            return Ok(None);
        };
        let response = serde_json::to_value(Response::Workspace {
            result,
            command_time: save.sessions.reported(event.thread_id.0),
        })?;
        let pointer = self.saves.key(&save.manifest())?;
        let responded = self
            .lease
            .respond(event, &response, None, Some(pointer.as_str()), &save.usage)
            .await?;

        Ok(Some(responded.is_some()))
    }

    /// Runs `event` in the running VM and records its answer, saving the VM first when the
    /// request or the workspace asks for a checkpoint; that save replaces `latest`. Returns
    /// whether the answer was recorded before the lease was lost.
    ///
    /// # Errors
    /// - The request fails to run, the VM fails to save, or the database or file store fails.
    async fn answer_running(
        &mut self,
        file_store: &dyn FileStore,
        event: &WorkspaceEvent,
        runner: &mut Runner,
        before: Usage,
        latest: &mut Save,
    ) -> Result<bool> {
        let request = parse(event)?;
        let checkpoint = request.checkpoint
            || request.tool == WorkspaceTool::Checkpoint
            || self.lease.workspace().consistency.workspace;
        let vm = self.vm.as_ref().expect(RUNNING);
        let result = answer(
            vm,
            runner,
            file_store,
            latest.vm.platform(),
            event.sequence_index,
            event.thread_id.0,
            request.tool,
        )
        .await?;
        let command_time = runner.command_time(vm.guest(), event.thread_id.0).await?;
        let vm_usage = before.then(vm.usage()?);
        self.through = event.sequence_index;
        let save = if checkpoint {
            Some(
                self.save(
                    file_store,
                    runner,
                    before,
                    Some(latest),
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
                event,
                &response,
                None,
                pointer.as_ref().map(ObjectKey::as_str),
                &vm_usage,
            )
            .await?;
        if responded.is_none() {
            return Ok(false);
        }
        if let Some(save) = save {
            self.saves
                .delete_replaced(file_store, latest, &save)
                .await?;
            *latest = save;
        }

        Ok(true)
    }

    /// Takes the final save of a deleted workspace, a hibernation, points the workspace at
    /// it and deletes every other object of the workspace. The VM is left stopped.
    ///
    /// # Errors
    /// - The hibernation, an upload, the database or a deletion fails.
    async fn die(
        &mut self,
        file_store: &dyn FileStore,
        runner: &Runner,
        before: Usage,
        latest: &Save,
    ) -> Result<End> {
        let Some(save) = self.hibernate(file_store, runner, before, latest).await? else {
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
        runner: &Runner,
        before: Usage,
        latest: &Save,
    ) -> Result<End> {
        let Some(save) = self.hibernate(file_store, runner, before, latest).await? else {
            return Ok(End::LeaseLost);
        };
        self.saves
            .delete_replaced(file_store, latest, &save)
            .await?;

        Ok(End::Hibernated(Box::new(save.vm)))
    }

    /// Hibernates the VM, which stops it and empties [`Holder::vm`], and commits the save as
    /// the workspace's checkpoint, returning it, or `None` when the lease is lost first.
    ///
    /// # Errors
    /// - The hibernation, an upload or the database fails.
    async fn hibernate(
        &mut self,
        file_store: &dyn FileStore,
        runner: &Runner,
        before: Usage,
        latest: &Save,
    ) -> Result<Option<Save>> {
        let save = self
            .save(
                file_store,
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

    /// Saves the VM, holding every request through [`Holder::through`], with the runner's
    /// sessions and its usage, `before` plus what the running QEMU process used, and uploads
    /// what `previous` didn't already store. A `Persist` save leaves the VM running; a
    /// `Hibernate` one kills it and empties [`Holder::vm`], or puts it back resumed if
    /// hibernating fails. The save isn't committed until the database points at it.
    ///
    /// # Assumptions
    /// - Killing a VM a hibernation stopped never fails: its QEMU process and cgroup are this
    ///   process's own.
    ///
    /// # Errors
    /// - The VM's usage can't be read, the VM fails to save, or the file store fails;
    ///   uploaded objects are then garbage.
    #[instrument(skip_all)]
    async fn save(
        &mut self,
        file_store: &dyn FileStore,
        runner: &Runner,
        before: Usage,
        previous: Option<&Save>,
        kind: CheckpointKind,
    ) -> Result<Save> {
        let vm = self.vm.as_mut().expect(RUNNING);
        let usage = before.then(vm.usage()?);
        self.generation += 1;
        let directory = Save::directory(self.lease.token(), self.generation);
        let manifest = match kind {
            CheckpointKind::Persist => vm.persist(&directory).await?,
            CheckpointKind::Hibernate => {
                let vm = self.vm.take().expect(RUNNING);
                match vm.hibernate(&directory).await {
                    Ok((manifest, stopped)) => {
                        stopped
                            .kill()
                            .await
                            .expect("A VM a hibernation stopped can always be killed");
                        manifest
                    }
                    Err(failed) => {
                        self.vm = Some(*failed.vm);
                        return Err(failed.error);
                    }
                }
            }
        };
        let save = Save {
            directory,
            vm: manifest,
            sessions: runner.clone(),
            usage,
            through: self.through,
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
            event.sequence_index.0
        );
    };

    Ok(request)
}

/// The workspace's answer recorded in `response`.
///
/// # Assumptions
/// - `response` is a workspace response this service recorded.
fn recorded(response: Value) -> WorkspaceResult {
    let Response::Workspace { result, .. } = serde_json::from_value(response)
        .expect("A workspace request's answer is a workspace response")
    else {
        panic!("A workspace request's answer is a workspace response");
    };

    result
}

/// Runs the workspace request at `sequence_index`, sent by `thread`, and returns its answer. A
/// request the workspace can't carry out is answered with an error.
///
/// # Errors
/// - The runner keeps failing over SSH; the VM is then treated as gone.
/// - The file store fails to take or give a file.
#[instrument(skip_all, fields(thread = thread))]
async fn answer(
    vm: &Qemu,
    runner: &mut Runner,
    file_store: &dyn FileStore,
    platform: &str,
    sequence_index: SequenceIndex,
    thread: i64,
    tool: WorkspaceTool,
) -> Result<WorkspaceResult> {
    let guest = vm.guest();
    Ok(match tool {
        WorkspaceTool::Shell(shell) => {
            runner
                .shell(guest, sequence_index.0, thread, &shell)
                .await?
        }
        WorkspaceTool::WriteStdin(write) => {
            runner.write_stdin(guest, sequence_index, &write).await?
        }
        WorkspaceTool::ReadFile { path } => {
            files::read_file(guest, file_store, GUEST_WORKSPACE, &path).await?
        }
        WorkspaceTool::WriteFile { path, key } => {
            files::write_file(guest, file_store, GUEST_WORKSPACE, &path, &key).await?
        }
        WorkspaceTool::Snapshot { include, exclude } => {
            files::snapshot(guest, file_store, GUEST_WORKSPACE, &include, &exclude).await?
        }
        WorkspaceTool::Checkpoint => WorkspaceResult::Checkpoint,
        WorkspaceTool::Clock => WorkspaceResult::Clock(vm.time().await?.into()),
        WorkspaceTool::Metadata => WorkspaceResult::Metadata(WorkspaceMetadata {
            directory: GUEST_WORKSPACE.into(),
            git_root: Runner::git_root(guest, GUEST_WORKSPACE).await?,
            platform: platform.into(),
        }),
    })
}
