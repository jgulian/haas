//! One claimed workspace: building or restoring its VM, answering its requests in order, from
//! the running VM or from a hibernation's disk, and the saves in between. Start at
//! [`Holder::lifecycle`]; [`Residency`] says where the VM is.
//!
//! The diagrams below follow a workspace's VM through each kind of claim, from the holder down
//! to the guest. How disks are stacked into layers, and what `memory.bin` is, is explained in
//! [`crate::vm::qemu`]. Every arrow carries a hidden `%% span:` comment naming the span that
//! marks it. `test_a_vm_is_built_saved_hibernated_and_woken` in `tests/sim/test_vm.py` checks a
//! real run against creating, saving, hibernating and waking, and
//! `test_a_vm_is_restored_from_a_save_after_a_crash` against creating, saving and restoring. A
//! bracketed `{{span}}` in a label is that span's mean length, and `{{a -> end of b}}` the mean
//! time from the end of `a` to the end of `b`, over the samples of the profile the diagram's
//! `%% profile:` names, which `scripts/profile.py diagrams` last wrote; the docs fill them in, or
//! leave the brackets out without a profile. A diagram's `%% title:` heads it when it's opened
//! on its own page, with `{{e2e}}`, the mean length of the whole flow each sample covers.
//!
//! Creating a VM for a new workspace, then taking its first save.
//!
//! ```mermaid
//! sequenceDiagram
//!     %% title: Creating a VM (E2E: {{e2e}})
//!     %% profile: vm-create
//!     participant WS as Workspace service
//!     participant DB as Database
//!     participant FS as File store
//!     participant D as Host disk files
//!     participant Q as QEMU
//!     participant G as Guest
//!     %% span: holder::lifecycle > holder::build
//!     WS->>FS: download the workspace's archive, or make an empty one when it has none [takes {{holder::archive}}]
//!     %% span: builder::spawn > builder::prepare
//!     WS->>D: copy the image's OS disk, build the workspace disk from the archive, copy the image's seed and SSH key [takes {{builder::prepare}}]
//!     %% span: builder::spawn > machine::launch
//!     WS->>Q: start QEMU on the new disks and wait until it answers commands [takes {{machine::launch}}]
//!     %% span: machine::launch > capabilities::launch
//!     WS->>Q: first adding each selected capability's devices to its command line [takes {{capabilities::launch}}]
//!     %% span: holder::build > qemu::wait_until_ready
//!     WS->>G: wait until the guest answers over SSH [takes {{qemu::wait_until_ready}}]
//!     %% span: qemu::wait_until_ready > capabilities::plug
//!     WS->>G: plug each selected capability [takes {{capabilities::plug}}]
//!     opt the workspace has a setup script
//!         %% span: holder::build > holder::setup
//!         WS->>G: run the setup script as root in /workspace [takes {{holder::setup}}]
//!     end
//!     %% span: holder::lifecycle > holder::save
//!     WS->>WS: take the workspace's first save, which holds no request yet [takes {{holder::save}}]
//!     %% span: checkpoint::persist > capabilities::unplug
//!     WS->>G: unplug each selected capability while the guest still runs [takes {{capabilities::unplug}}]
//!     %% span: checkpoint::persist > checkpoint::begin
//!     WS->>D: delete host disk files the running VM's disks no longer use, which no committed save needs [takes {{checkpoint::begin}}]
//!     %% span: checkpoint::persist > chain::overlays
//!     WS->>D: create a new, empty layer for each disk [takes {{chain::overlays}}]
//!     %% span: checkpoint::pause > machine::stop
//!     WS->>Q: pause the CPUs [takes {{machine::stop}}]
//!     %% span: checkpoint::pause > migration::snapshot
//!     WS->>Q: send new writes to the new layers, which leaves the old top layers unchanged [takes {{migration::snapshot}}]
//!     %% span: checkpoint::pause > migration::migrate
//!     Q->>D: write the guest's memory to memory.bin [takes {{migration::migrate}}]
//!     %% span: checkpoint::pause > machine::cont
//!     WS->>Q: start the CPUs again [takes {{machine::cont}}]
//!     %% span: checkpoint::pause > machine::set_clock
//!     WS->>G: set the clock, which stood still while paused [takes {{machine::set_clock}}]
//!     %% span: checkpoint::persist > capabilities::plug
//!     WS->>G: plug each selected capability again [takes {{capabilities::plug}}]
//!     %% span: checkpoint::persist > checkpoint::publish
//!     WS->>D: flush the saved layers and memory.bin to disk [takes {{checkpoint::publish}}]
//!     %% span end: holder::lifecycle > holder::save
//!     WS->>FS: upload the save's files, then its manifest [takes {{checkpoint::publish -> end of holder::save}}]
//!     %% span: holder::lifecycle > workspace_lease::mark_ready
//!     WS->>DB: mark the workspace ready, pointing it at the save [takes {{workspace_lease::mark_ready}}]
//! ```
//!
//! Saving a running VM, after the requests that ask for it.
//!
//! ```mermaid
//! sequenceDiagram
//!     %% title: Saving a running VM (E2E: {{e2e}})
//!     %% profile: vm-save
//!     participant WS as Workspace service
//!     participant DB as Database
//!     participant FS as File store
//!     participant D as Host disk files
//!     participant Q as QEMU
//!     participant G as Guest
//!     loop each request the running VM answers
//!         %% span: holder::lifecycle > holder::answer_running
//!         WS->>WS: take the next request [the whole request takes {{holder::answer_running}}]
//!         %% span: holder::answer_running > holder::answer
//!         WS->>G: run the request in the guest [takes {{holder::answer}}]
//!         opt the request, or the workspace's consistency, asks for a save
//!             %% span: holder::answer_running > holder::save
//!             WS->>WS: save the VM, holding this request and every earlier one [takes {{holder::save}}]
//!             %% span: checkpoint::persist > capabilities::unplug
//!             WS->>G: unplug each selected capability while the guest still runs [takes {{capabilities::unplug}}]
//!             %% span: checkpoint::persist > checkpoint::begin
//!             WS->>D: delete host disk files the running VM's disks no longer use, which no committed save needs [takes {{checkpoint::begin}}]
//!             %% span: checkpoint::persist > chain::overlays
//!             WS->>D: create a new, empty layer for each disk [takes {{chain::overlays}}]
//!             %% span: checkpoint::pause > machine::stop
//!             WS->>Q: pause the CPUs [takes {{machine::stop}}]
//!             %% span: checkpoint::pause > migration::snapshot
//!             WS->>Q: send new writes to the new layers, which leaves the old top layers unchanged [takes {{migration::snapshot}}]
//!             %% span: checkpoint::pause > migration::migrate
//!             Q->>D: write the guest's memory to memory.bin [takes {{migration::migrate}}]
//!             %% span: checkpoint::pause > machine::cont
//!             WS->>Q: start the CPUs again [takes {{machine::cont}}]
//!             %% span: checkpoint::pause > machine::set_clock
//!             WS->>G: set the clock, which stood still while paused [takes {{machine::set_clock}}]
//!             %% span: checkpoint::persist > capabilities::plug
//!             WS->>G: plug each selected capability again [takes {{capabilities::plug}}]
//!             %% span: checkpoint::persist > checkpoint::publish
//!             WS->>D: flush the saved layers and memory.bin to disk [takes {{checkpoint::publish}}]
//!             %% span end: holder::answer_running > holder::save
//!             WS->>FS: upload the files the last save didn't have, then the save's manifest [takes {{checkpoint::publish -> end of holder::save}}]
//!         end
//!         %% span: holder::answer_running > workspace_lease::respond
//!         WS->>DB: record the answer, and point the workspace at the new save if there is one [takes {{workspace_lease::respond}}]
//!         opt a save was taken
//!             %% span: holder::answer_running > save::delete_replaced
//!             WS->>FS: delete the objects only the replaced save used, and its memory.bin on this host [takes {{save::delete_replaced}}]
//!         end
//!         %% span end: holder::lifecycle > holder::answer_running
//!         WS->>WS: done with the request
//!     end
//! ```
//!
//! Restoring a VM from a save taken while it ran, as after the holder before crashed.
//!
//! ```mermaid
//! sequenceDiagram
//!     %% title: Restoring from a save (E2E: {{e2e}})
//!     %% profile: vm-restore
//!     participant WS as Workspace service
//!     participant DB as Database
//!     participant FS as File store
//!     participant D as Host disk files
//!     participant Q as QEMU
//!     participant G as Guest
//!     %% span: holder::lifecycle > save::fetch
//!     WS->>FS: fetch the manifest of the save the workspace points at [takes {{save::fetch}}]
//!     %% span: holder::lifecycle > workspace_lease::rollback
//!     WS->>DB: roll back every answer the save doesn't hold, so those requests run again [takes {{workspace_lease::rollback}}]
//!     %% span: holder::lifecycle > holder::wake
//!     WS->>WS: restore the VM from the save [takes {{holder::wake}}]
//!     %% span: holder::wake > save::download
//!     WS->>FS: download the save's files this host doesn't have [takes {{save::download}}]
//!     %% span: qemu::restore > checkpoint::unpack
//!     WS->>D: add a new, empty layer on top of each saved disk, so the save's files stay unchanged [takes {{checkpoint::unpack}}]
//!     %% span: qemu::restore > machine::launch
//!     WS->>Q: start QEMU paused, waiting to load the saved memory [takes {{machine::launch}}]
//!     %% span: machine::launch > capabilities::launch
//!     WS->>Q: first adding the devices of each capability the save selects to its command line [takes {{capabilities::launch}}]
//!     %% span: qemu::restore > migration::load
//!     WS->>Q: load memory.bin into QEMU and start the CPUs [takes {{migration::load}}]
//!     %% span: qemu::restore > machine::set_clock
//!     WS->>G: set the clock, which is still at the time of the save [takes {{machine::set_clock}}]
//!     %% span: holder::wake > qemu::wait_until_ready
//!     WS->>G: wait until the guest answers over SSH [takes {{qemu::wait_until_ready}}]
//!     %% span: qemu::wait_until_ready > capabilities::plug
//!     WS->>G: plug each selected capability [takes {{capabilities::plug}}]
//!     %% span: holder::wake > workspace_lease::answered_after
//!     WS->>DB: read the requests answered after the save, of which the rollback left none [takes {{workspace_lease::answered_after}}]
//!     %% span end: holder::lifecycle > holder::wake
//!     WS->>WS: the VM runs again from the save, and the rolled-back requests are answered next
//! ```
//!
//! Hibernating a VM when its workspace goes idle. A deleted workspace takes the same hibernation,
//! then deletes every other object and its host directory.
//!
//! ```mermaid
//! sequenceDiagram
//!     %% title: Hibernating an idle VM (E2E: {{e2e}})
//!     %% profile: vm-hibernate
//!     participant WS as Workspace service
//!     participant DB as Database
//!     participant FS as File store
//!     participant D as Host disk files
//!     participant Q as QEMU
//!     participant G as Guest
//!     loop each time the workspace goes idle
//!         %% span: holder::lifecycle > holder::rest
//!         WS->>WS: no request came and no command ran for the idle timeout
//!         %% span: holder::rest > holder::hibernate
//!         WS->>WS: hibernate the VM [takes {{holder::hibernate}}]
//!         %% span: holder::hibernate > holder::save
//!         WS->>WS: take the save, holding every answered request [takes {{holder::save}}]
//!         %% span: checkpoint::hibernate > capabilities::unplug
//!         WS->>G: unplug each selected capability while the guest still runs [takes {{capabilities::unplug}}]
//!         %% span: checkpoint::hibernate > checkpoint::begin
//!         WS->>D: delete host disk files the running VM's disks no longer use, which no committed save needs [takes {{checkpoint::begin}}]
//!         %% span: checkpoint::hibernate > checkpoint::guest_sync
//!         WS->>G: run sync in the guest over SSH, flushing its writes to disk [takes {{checkpoint::guest_sync}}]
//!         %% span: checkpoint::hibernate > checkpoint::fsfreeze
//!         WS->>G: freeze the filesystems, so nothing writes to the disks [takes {{checkpoint::fsfreeze}}]
//!         %% span: checkpoint::hibernate > machine::stop
//!         WS->>Q: pause the CPUs [takes {{machine::stop}}]
//!         %% span: checkpoint::hibernate > migration::migrate
//!         Q->>D: write the guest's memory to memory.bin [takes {{migration::migrate}}]
//!         %% span: checkpoint::hibernate > chain::flatten
//!         WS->>D: merge each disk's layers into one file [takes {{chain::flatten}}]
//!         %% span: checkpoint::hibernate > checkpoint::publish
//!         WS->>D: flush the merged disks and memory.bin to disk [takes {{checkpoint::publish}}]
//!         %% span: holder::save > qemu::kill
//!         WS->>Q: stop the QEMU process [takes {{qemu::kill}}]
//!         %% span: qemu::kill > capabilities::close
//!         WS->>Q: first closing each selected capability [takes {{capabilities::close}}]
//!         %% span end: holder::hibernate > holder::save
//!         WS->>FS: upload the files the last save didn't have, then the save's manifest [takes {{qemu::kill -> end of holder::save}}]
//!         %% span: holder::hibernate > workspace_lease::set_checkpoint
//!         WS->>DB: point the workspace at the hibernation [takes {{workspace_lease::set_checkpoint}}]
//!         %% span: holder::rest > save::delete_replaced
//!         WS->>FS: delete the objects only the replaced save used, and its memory.bin on this host [takes {{save::delete_replaced}}]
//!         %% span: workspace::serve > checkpoint::remove_unused_disks
//!         WS->>D: delete the disk files the hibernation doesn't use, keeping the rest for a quick wake on this host [takes {{checkpoint::remove_unused_disks}}]
//!         %% span: workspace::serve > workspace_lease::release
//!         WS->>DB: release the lease, so the workspace's next request claims it again [takes {{workspace_lease::release}}]
//!     end
//! ```
//!
//! Waking a hibernated VM: requests are answered from its disk while they can be, and the first
//! one that can't restores it.
//!
//! ```mermaid
//! sequenceDiagram
//!     %% title: Waking a hibernated VM (E2E: {{e2e}})
//!     %% profile: vm-wake
//!     participant WS as Workspace service
//!     participant DB as Database
//!     participant FS as File store
//!     participant D as Host disk files
//!     participant Q as QEMU
//!     participant G as Guest
//!     %% span: holder::lifecycle > save::fetch
//!     WS->>FS: fetch the manifest of the save the workspace points at [takes {{save::fetch}}]
//!     %% span: holder::lifecycle > workspace_lease::rollback
//!     WS->>DB: roll back every answer the save doesn't hold, so those requests run again [takes {{workspace_lease::rollback}}]
//!     %% span: holder::lifecycle > holder::hibernated
//!     WS->>WS: take up the hibernation without starting the VM [takes {{holder::hibernated}}]
//!     %% span: holder::hibernated > save::download
//!     WS->>FS: download the hibernation's files this host doesn't have
//!     %% span: holder::hibernated > workspace_lease::answered_after
//!     WS->>DB: read the writes answered from the hibernation's disk since the save, as pending
//!     loop each request, until one needs the VM
//!         %% span: holder::lifecycle > holder::answer_offline
//!         WS->>D: look the request's path up on the hibernation's workspace disk with debugfs [takes {{holder::answer_offline}}]
//!         opt only a file read or write the guest is certain to answer the same way
//!             %% span: holder::answer_offline > workspace_lease::respond
//!             WS->>DB: record the answer, moving checkpoint_through past it without a new save [takes {{workspace_lease::respond}}]
//!         end
//!     end
//!     %% span: holder::lifecycle > holder::wake
//!     WS->>WS: the request needs the VM: restore it from the hibernation [takes {{holder::wake}}]
//!     %% span: holder::wake > save::download
//!     WS->>FS: download the save's files this host doesn't have, which by now is none
//!     %% span: qemu::restore > checkpoint::unpack
//!     WS->>D: add a new, empty layer on top of each saved disk, so the save's files stay unchanged [takes {{checkpoint::unpack}}]
//!     %% span: qemu::restore > machine::launch
//!     WS->>Q: start QEMU paused, waiting to load the saved memory [takes {{machine::launch}}]
//!     %% span: machine::launch > capabilities::launch
//!     WS->>Q: first adding the devices of each capability the save selects to its command line [takes {{capabilities::launch}}]
//!     %% span: qemu::restore > migration::load
//!     WS->>Q: load memory.bin into QEMU and start the CPUs [takes {{migration::load}}]
//!     %% span: qemu::restore > checkpoint::thaw
//!     WS->>G: unfreeze the filesystems the hibernation froze [takes {{checkpoint::thaw}}]
//!     %% span: qemu::restore > machine::set_clock
//!     WS->>G: set the clock, which is still at the time of the save [takes {{machine::set_clock}}]
//!     %% span: holder::wake > qemu::wait_until_ready
//!     WS->>G: wait until the guest answers over SSH [takes {{qemu::wait_until_ready}}]
//!     %% span: qemu::wait_until_ready > capabilities::plug
//!     WS->>G: plug each selected capability [takes {{capabilities::plug}}]
//!     %% span: holder::wake > workspace_lease::answered_after
//!     WS->>DB: read the requests answered from the hibernation's disk since the save
//!     loop each write answered from the hibernation's disk, in order
//!         %% span: holder::wake > files::write_file
//!         WS->>G: write the file again through the guest, panicking if the answer differs from the one given [takes {{files::write_file}}]
//!     end
//!     %% span end: holder::lifecycle > holder::wake
//!     WS->>WS: the VM runs again, holding every answered request, and answers the request that woke it
//! ```

use std::time::{Duration, Instant};

use anyhow::{Result, bail};
use serde_json::Value;
use tokio::time::sleep;
use tracing::{Instrument, info_span, instrument};

use super::{
    WorkspaceArgs, files,
    offline::{self, Pending},
    remove_directory,
    runner::Runner,
    save::{Save, Saves},
};
use crate::{
    capabilities::{CapabilityHandles, CapabilityProvider},
    database::{Database, SequenceIndex, WorkspaceEvent, WorkspaceLease, WorkspaceState},
    file_store::{FileStore, ObjectKey},
    harness::contract::{Request, Response},
    timing::{POLL_INTERVAL, WORKSPACE_SETUP_LIMIT},
    tools::{WorkspaceMetadata, WorkspaceRequest, WorkspaceResult, WorkspaceTool},
    vm::{
        GUEST_WORKSPACE, Usage,
        qemu::{CheckpointKind, ImageMetadata, Images, Manifest, Qemu, Recipe},
        quote,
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
    #[instrument(skip_all)]
    pub(super) async fn lifecycle(
        &mut self,
        database: &Database,
        file_store: &dyn FileStore,
        capability_provider: &CapabilityProvider,
        capability_handles: &CapabilityHandles,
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
                    CheckpointKind::Persist => {
                        self.wake(file_store, capability_provider, capability_handles, save)
                            .await?
                    }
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
                                return self
                                    .rest(file_store, capability_provider, runner, *before, latest)
                                    .await;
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
                return Ok(End::LeaseLost);
            }
            idle_since = Instant::now();
        }
    }

    /// Builds the workspace's image if this host lacks it, downloads the workspace's archive
    /// into a fresh host directory and starts its VM with the capabilities the workspace
    /// selected, bound to `capability_handles`, waiting until
    /// the runner can use it and its capabilities are plugged, then runs the workspace's setup
    /// script as root in the workspace directory, which by then holds the archive's files.
    ///
    /// # Errors
    /// - The image can't be built, the archive can't be downloaded, QEMU fails to start, or
    ///   the guest never answers SSH.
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
        let image = Images::new(&args.workspace_image_root)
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
            .identity(image.identity_file)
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

    /// Restores the VM from `save`, with the capabilities it was saved with, downloading only
    /// the files the host directory lacks and binding them to `capability_handles`, then replays through it, in order, the writes answered from its disk
    /// after it, so the VM holds every answered request.
    ///
    /// # Assumptions
    /// - The rollback left only the answers the checkpoint holds, so every answer after `save`
    ///   was given from its disk.
    ///
    /// # Errors
    /// - A download fails, the VM fails to restore or answer SSH, a replayed write fails to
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
    #[instrument(skip_all)]
    async fn die(
        &mut self,
        file_store: &dyn FileStore,
        capability_provider: &CapabilityProvider,
        runner: &Runner,
        before: Usage,
        latest: &Save,
    ) -> Result<End> {
        let Some(save) = self
            .hibernate(file_store, capability_provider, runner, before, latest)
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
    #[instrument(skip_all)]
    async fn rest(
        &mut self,
        file_store: &dyn FileStore,
        capability_provider: &CapabilityProvider,
        runner: &Runner,
        before: Usage,
        latest: &Save,
    ) -> Result<End> {
        let Some(save) = self
            .hibernate(file_store, capability_provider, runner, before, latest)
            .await?
        else {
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
        capability_provider: &CapabilityProvider,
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
            CheckpointKind::Persist => vm.persist(&directory, capability_provider).await?,
            CheckpointKind::Hibernate => {
                let vm = self.vm.take().expect(RUNNING);
                match vm.hibernate(&directory, capability_provider).await {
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
