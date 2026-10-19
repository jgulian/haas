//! One claimed workspace: building or restoring its VM, answering its requests in order, from
//! the running VM or from a hibernation's disk, and the saves in between. Start at
//! [`WorkspaceClaim::lifecycle`]; [`Residency`] says where the VM is.
//!
//! The diagrams below follow a workspace's VM through each kind of claim, from the claim down
//! to the guest. How disks and RAM are stacked into layers, and what `memory.bin` is, is
//! explained in [`crate::workspace::vm::qemu`]. Every arrow carries a hidden `%% span:` comment naming the
//! span that marks it. `test_a_vm_is_restored_from_a_save_after_a_crash` in
//! `tests/sim/test_vm.py` checks a real run against creating, saving and restoring. A
//! bracketed `{{span}}` in a label is that span's mean length, and `{{a -> end of b}}` the mean
//! time from the end of `a` to the end of `b`, over the profiles `scripts/profile.py diagrams`
//! last gathered; the docs fill them in, or leave the brackets out without a measurement. A
//! diagram's `%% title:` heads it when it's opened on its own page.
//!
//! Creating a VM for a new workspace, then taking its first save.
//!
//! [`create_vm.mmd`](diagram:src/workspace/claim/diagrams/create_vm.mmd)
//!
//! Saving a running VM, after the requests that ask for it.
//!
//! [`save_running_vm.mmd`](diagram:src/workspace/claim/diagrams/save_running_vm.mmd)
//!
//! Restoring a VM from a save taken while it ran, as after the holder before crashed.
//!
//! [`restore_from_save.mmd`](diagram:src/workspace/claim/diagrams/restore_from_save.mmd)
//!
//! Hibernating a VM when its workspace goes idle. A deleted workspace takes the same hibernation,
//! then deletes every other object and its host directory.
//!
//! [`hibernate_idle_vm.mmd`](diagram:src/workspace/claim/diagrams/hibernate_idle_vm.mmd)
//!
//! Waking a hibernated VM: requests are answered from its disk while they can be, and the first
//! one that can't restores it.
//!
//! [`wake_hibernated_vm.mmd`](diagram:src/workspace/claim/diagrams/wake_hibernated_vm.mmd)

use std::time::{Duration, Instant};

use anyhow::{Result, bail};
use serde_json::Value;
use tracing::{Instrument, info_span, instrument};

use super::{
    WorkspaceArgs,
    capabilities::{CapabilityHandles, CapabilityProvider},
    files,
    offline::{self, PendingWrites},
    remove_directory,
    runner::Runner,
    save::{Save, Saves},
    vm::{
        GUEST_WORKSPACE,
        qemu::{ImageMetadata, Manifest, Qemu, Recipe, SnapshotPurpose, VmImageCache},
        quote,
    },
};
use crate::{
    database::{
        Database, SequenceIndex, Signal, Usage, WorkspaceEvent, WorkspaceLease, WorkspaceState,
    },
    file_store::{FileStore, ObjectKey},
    harness::contract::{Request, Response},
    timing::WORKSPACE_SETUP_LIMIT,
    tools::{WorkspaceMetadata, WorkspaceRequest, WorkspaceResult, WorkspaceTool},
};

/// Why a running workspace's VM is in its claim's slot.
const RUNNING: &str = "A running workspace's VM is in its claim's slot";

/// How a held workspace's lifecycle ended, when nothing failed.
pub(super) enum ClaimEnd {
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
    /// The VM runs, in the claim's slot.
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
    Hibernated { save: Save, pending: PendingWrites },
}

/// One claimed workspace: the lease, where its saves live, how many saves this claim has
/// taken, the last request its VM holds the effects of, and the VM while it runs, for whoever
/// ends the claim to kill.
pub(super) struct WorkspaceClaim<'a> {
    lease: &'a WorkspaceLease,
    pub(super) saves: Saves,
    generation: u64,
    through: SequenceIndex,
    pub(super) vm: Option<Qemu>,
}

impl<'a> WorkspaceClaim<'a> {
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
    /// its effects. A VM it starts stays in [`WorkspaceClaim::vm`] for the caller to kill.
    ///
    /// # Assumptions
    /// - A ready workspace has a `checkpoint_pointer`: `mark_ready` sets both together, and
    ///   nothing clears it.
    /// - The workspace's row is never deleted.
    ///
    /// # Errors
    /// - The archive or a save can't be downloaded, the VM fails to start or save, a request
    ///   fails to run, or the database or file store fails.
    #[instrument(skip_all, fields(workspace = self.lease.workspace().id.0))]
    pub(super) async fn lifecycle(
        &mut self,
        database: &Database,
        file_store: &dyn FileStore,
        capability_provider: &CapabilityProvider,
        capability_handles: &CapabilityHandles,
        args: &WorkspaceArgs,
    ) -> Result<ClaimEnd> {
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

                return Ok(ClaimEnd::Dead);
            }
            WorkspaceState::Deleted => unreachable!("A deleted workspace is never claimed"),
            WorkspaceState::Requested => {
                self.build(file_store, capability_provider, capability_handles, args)
                    .await?;
                let runner = Runner::default();
                let before = Usage::default();
                let save = self
                    .save(
                        file_store,
                        capability_provider,
                        &runner,
                        before,
                        None,
                        SnapshotPurpose::Checkpoint,
                    )
                    .await?;
                if !self
                    .lease
                    .mark_ready(self.saves.key(&save.manifest())?.as_str(), &save.usage)
                    .await?
                {
                    return Ok(ClaimEnd::LeaseLost);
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
                    return Ok(ClaimEnd::LeaseLost);
                }
                match save.vm.purpose() {
                    SnapshotPurpose::Hibernate => self.hibernated(file_store, save).await?,
                    SnapshotPurpose::Checkpoint => {
                        self.wake(file_store, capability_provider, capability_handles, save)
                            .await?
                    }
                }
            }
        };

        let idle_timeout = Duration::from_secs(args.workspace_idle_timeout_secs);
        let mut idle_since = Instant::now();
        let mut changes = database.subscribe();
        loop {
            let current = database
                .workspace(workspace.id)
                .await?
                .expect("The workspace row is never deleted");
            if current.state == WorkspaceState::Dead {
                // The final save is a hibernation, which needs the VM.
                if let Residency::Hibernated { save, .. } = residency {
                    residency = self
                        .wake(file_store, capability_provider, capability_handles, save)
                        .await?;
                }
                let Residency::Running {
                    runner,
                    before,
                    latest,
                } = &residency
                else {
                    unreachable!("A woken workspace runs");
                };

                return self
                    .die(file_store, capability_provider, runner, *before, latest)
                    .await;
            }

            let Some(event) = self.lease.next_event().await? else {
                match &mut residency {
                    Residency::Hibernated { save, .. } => {
                        return Ok(ClaimEnd::Hibernated(Box::new(save.vm.clone())));
                    }
                    Residency::Running {
                        runner,
                        before,
                        latest,
                    } => {
                        if idle_since.elapsed() >= idle_timeout {
                            let vm = self.vm.as_ref().expect(RUNNING);
                            if !runner.running(vm.guest()).await? {
                                return self
                                    .rest(file_store, capability_provider, runner, *before, latest)
                                    .await;
                            }
                            // A running command keeps the workspace awake for another timeout.
                            idle_since = Instant::now();
                        }
                    }
                }
                // A request or a death changes the workspace's row or queue.
                changes
                    .changed(
                        |signal| signal == Signal::Workspace(workspace.id),
                        Some(idle_since + idle_timeout),
                    )
                    .await?;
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
                        residency = self
                            .wake(file_store, capability_provider, capability_handles, save)
                            .await?;
                        continue;
                    };
                    responded
                }
                Residency::Running {
                    runner,
                    before,
                    latest,
                } => {
                    self.answer_running(
                        file_store,
                        capability_provider,
                        &event,
                        runner,
                        *before,
                        latest,
                    )
                    .await?
                }
            };
            if !responded {
                return Ok(ClaimEnd::LeaseLost);
            }
            idle_since = Instant::now();
        }
    }

    /// Builds the workspace's image if this host lacks it, downloads the workspace's archive
    /// into a fresh host directory and starts its VM with the capabilities the workspace
    /// selected, bound to `capability_handles`, waiting until
    /// the runner can use it and its capabilities have resumed, then runs the workspace's setup
    /// script as root in the workspace directory, which by then holds the archive's files.
    ///
    /// # Errors
    /// - The image can't be built, the archive can't be downloaded, QEMU fails to start, or
    ///   the guest is never ready.
    /// - The setup script exits non-zero or outlives its limit. The workspace stays requested,
    ///   so the next holder builds it again.
    #[instrument(skip_all)]
    async fn build(
        &mut self,
        file_store: &dyn FileStore,
        capability_provider: &CapabilityProvider,
        capability_handles: &CapabilityHandles,
        args: &WorkspaceArgs,
    ) -> Result<()> {
        let workspace = self.lease.workspace();
        let recipe = workspace
            .image
            .clone()
            .unwrap_or_else(|| Recipe::from(args.workspace_default_image));
        let image = VmImageCache::new(&args.workspace_image_root)
            .ensure(&recipe, capability_provider, args.workspace_accelerator)
            .await?;
        let root = ImageMetadata::read(&image.disk).await?.root;

        // Whatever an earlier holder left here belongs to no save.
        let directory = self.saves.directory();
        remove_directory(directory).await?;
        tokio::fs::create_dir_all(directory).await?;
        let archive = async {
            match &workspace.artifact_pointer {
                Some(pointer) => {
                    let archive = directory.join("archive.tar.gz");
                    file_store
                        .get_file(&ObjectKey::new(pointer.as_str())?, &archive)
                        .await?;
                    anyhow::Ok(Some(archive))
                }
                None => Ok(None),
            }
        }
        .instrument(info_span!("archive"))
        .await?;

        let devices = &workspace.device_config;
        let started = Qemu::builder(&image.disk)
            .resources(devices.resources)
            .capabilities(devices.capabilities.clone())
            .seed(&image.seed)
            .accelerator(args.workspace_accelerator)
            .spawn(
                archive.as_deref(),
                directory,
                self.lease.token(),
                capability_provider,
                capability_handles,
            )
            .await?;
        let started = self.vm.insert(started);
        if let Some(archive) = archive {
            tokio::fs::remove_file(archive).await?;
        }
        started.wait_until_ready(capability_provider).await?;

        if let Some(setup) = &workspace.setup {
            let command = format!("cd {GUEST_WORKSPACE} && {root} -n sh -c {}", quote(setup));
            let output = started
                .guest()
                .exec_with_input(&command, &[], Some(WORKSPACE_SETUP_LIMIT))
                .instrument(info_span!("setup"))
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
    #[instrument(skip_all)]
    async fn hibernated(&self, file_store: &dyn FileStore, save: Save) -> Result<Residency> {
        self.saves.download(file_store, &save).await?;
        let mut pending = PendingWrites::default();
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

    /// Restores the VM from `save`, with the capabilities it was saved with, downloading only
    /// the files the host directory lacks and binding them to `capability_handles`, then replays through it, in order, the writes answered from its disk
    /// after it, so the VM holds every answered request.
    ///
    /// # Assumptions
    /// - The rollback left only the answers the checkpoint holds, so every answer after `save`
    ///   was given from its disk.
    ///
    /// # Errors
    /// - A download fails, the VM fails to restore or become ready, a replayed write fails to
    ///   run, or the database or file store fails.
    #[instrument(skip_all)]
    async fn wake(
        &mut self,
        file_store: &dyn FileStore,
        capability_provider: &CapabilityProvider,
        capability_handles: &CapabilityHandles,
        save: Save,
    ) -> Result<Residency> {
        self.saves.download(file_store, &save).await?;
        let restored = Qemu::restore(
            save.vm.clone(),
            self.saves.directory(),
            self.lease.token(),
            capability_provider,
            capability_handles,
        )
        .await?;
        let vm = self.vm.insert(restored);
        vm.wait_until_ready(capability_provider).await?;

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
    #[instrument(skip_all)]
    async fn answer_offline(
        &self,
        file_store: &dyn FileStore,
        event: &WorkspaceEvent,
        save: &Save,
        pending: &mut PendingWrites,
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
    #[instrument(skip_all)]
    async fn answer_running(
        &mut self,
        file_store: &dyn FileStore,
        capability_provider: &CapabilityProvider,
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
                    capability_provider,
                    runner,
                    before,
                    Some(latest),
                    SnapshotPurpose::Checkpoint,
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
    #[instrument(skip_all)]
    async fn die(
        &mut self,
        file_store: &dyn FileStore,
        capability_provider: &CapabilityProvider,
        runner: &Runner,
        before: Usage,
        latest: &Save,
    ) -> Result<ClaimEnd> {
        let Some(save) = self
            .hibernate(file_store, capability_provider, runner, before, latest)
            .await?
        else {
            return Ok(ClaimEnd::LeaseLost);
        };
        self.saves
            .delete_unreferenced(file_store, Some(&save))
            .await?;

        Ok(ClaimEnd::Dead)
    }

    /// Hibernates an idle workspace, points it at the save and deletes the objects the save
    /// replaces. The VM is left stopped.
    ///
    /// # Errors
    /// - The hibernation, an upload, the database or a deletion fails.
    #[instrument(skip_all)]
    async fn rest(
        &mut self,
        file_store: &dyn FileStore,
        capability_provider: &CapabilityProvider,
        runner: &Runner,
        before: Usage,
        latest: &Save,
    ) -> Result<ClaimEnd> {
        let Some(save) = self
            .hibernate(file_store, capability_provider, runner, before, latest)
            .await?
        else {
            return Ok(ClaimEnd::LeaseLost);
        };
        self.saves
            .delete_replaced(file_store, latest, &save)
            .await?;

        Ok(ClaimEnd::Hibernated(Box::new(save.vm)))
    }

    /// Hibernates the VM, which stops it and empties [`WorkspaceClaim::vm`], and commits the save as
    /// the workspace's checkpoint, returning it, or `None` when the lease is lost first.
    ///
    /// # Errors
    /// - The hibernation, an upload or the database fails.
    #[instrument(skip_all)]
    async fn hibernate(
        &mut self,
        file_store: &dyn FileStore,
        capability_provider: &CapabilityProvider,
        runner: &Runner,
        before: Usage,
        latest: &Save,
    ) -> Result<Option<Save>> {
        let save = self
            .save(
                file_store,
                capability_provider,
                runner,
                before,
                Some(latest),
                SnapshotPurpose::Hibernate,
            )
            .await?;
        let committed = self
            .lease
            .set_checkpoint(self.saves.key(&save.manifest())?.as_str(), &save.usage)
            .await?;

        Ok(committed.then_some(save))
    }

    /// Saves the VM, holding every request through [`WorkspaceClaim::through`], with the runner's
    /// sessions and its usage, `before` plus what the running QEMU process used, and uploads
    /// what `previous` didn't already store. A `Checkpoint` save leaves the VM running; a
    /// `Hibernate` one then kills it, empties [`WorkspaceClaim::vm`] and flattens the save. The
    /// save isn't committed until the database points at it.
    ///
    /// # Assumptions
    /// - Killing the VM never fails: its QEMU process and cgroup are this process's own.
    ///
    /// # Errors
    /// - The VM's usage can't be read, or the file store fails; uploaded objects are then
    ///   garbage.
    #[instrument(skip_all)]
    async fn save(
        &mut self,
        file_store: &dyn FileStore,
        capability_provider: &CapabilityProvider,
        runner: &Runner,
        before: Usage,
        previous: Option<&Save>,
        purpose: SnapshotPurpose,
    ) -> Result<Save> {
        let vm = self.vm.as_mut().expect(RUNNING);
        let usage = before.then(vm.usage()?);
        self.generation += 1;
        let directory = Save::directory(self.lease.token(), self.generation);
        let mut manifest = vm.snapshot(&directory, purpose, capability_provider).await;
        if purpose == SnapshotPurpose::Hibernate {
            self.vm
                .take()
                .expect(RUNNING)
                .kill()
                .await
                .expect("A VM this process started can always be killed");
            manifest = manifest
                .flatten(self.saves.directory(), self.lease.token())
                .await;
        }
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
/// - The runner keeps failing; the VM is then treated as gone.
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
