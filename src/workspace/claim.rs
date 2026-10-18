//! One claimed workspace: building or restoring its VM, answering its requests in order, from
//! the running VM or from a hibernation's disk, and the saves in between. Start at
//! [`WorkspaceClaim::lifecycle`]; [`Residency`] says where the VM is.
//!
//! The diagrams below follow a workspace's VM through each kind of claim, from the claim down
//! to the guest. How disks and RAM are stacked into layers, and what `memory.bin` is, is
//! explained in [`crate::vm::qemu`]. Every arrow carries a hidden `%% span:` comment naming the
//! span that marks it. `test_a_vm_is_built_saved_hibernated_and_woken` in `tests/sim/test_vm.py` checks a
//! real run against creating, saving, hibernating and waking, and
//! `test_a_vm_is_restored_from_a_save_after_a_crash` against creating, saving and restoring. A
//! bracketed `{{span}}` in a label is that span's mean length, and `{{a -> end of b}}` the mean
//! time from the end of `a` to the end of `b`, over the profiles `scripts/profile.py diagrams`
//! last gathered; the docs fill them in, or leave the brackets out without a measurement. A
//! diagram's `%% title:` heads it when it's opened on its own page.
//!
//! Creating a VM for a new workspace, then taking its first save.
//!
//! ```mermaid
//! sequenceDiagram
//!     %% title: Creating a VM
//!     participant WS as Workspace service
//!     participant DB as Database
//!     participant FS as File store
//!     participant D as Host disk files
//!     participant Q as QEMU
//!     participant G as Guest
//!     %% span: claim::lifecycle > claim::build
//!     WS->>FS: download the workspace's archive, or make an empty one when it has none [takes {{claim::archive}}]
//!     %% span: builder::spawn > builder::prepare
//!     WS->>D: copy the image's OS disk, build the workspace disk from the archive, copy the image's seed and SSH key [takes {{builder::prepare}}]
//!     %% span: builder::spawn > machine::launch
//!     WS->>Q: start QEMU on the new disks and wait until it answers commands [takes {{machine::launch}}]
//!     %% span: machine::launch > capabilities::launch
//!     WS->>Q: first adding each selected capability's devices to its command line [takes {{capabilities::launch}}]
//!     %% span: claim::build > qemu::wait_until_ready
//!     WS->>G: wait until the guest answers over SSH [takes {{qemu::wait_until_ready}}]
//!     %% span: qemu::wait_until_ready > capabilities::after_resume
//!     WS->>G: resume each selected capability [takes {{capabilities::after_resume}}]
//!     opt the workspace has a setup script
//!         %% span: claim::build > claim::setup
//!         WS->>G: run the setup script as root in /workspace [takes {{claim::setup}}]
//!     end
//!     %% span: claim::lifecycle > claim::save
//!     WS->>WS: take the workspace's first save, which holds no request yet [takes {{claim::save}}]
//!     %% span: checkpoint::snapshot > capabilities::before_snapshot
//!     WS->>G: prepare each selected capability for the snapshot while the guest still runs [takes {{capabilities::before_snapshot}}]
//!     %% span: checkpoint::snapshot > checkpoint::begin
//!     WS->>D: delete host disk files the running VM's disks no longer use, which no committed save needs [takes {{checkpoint::begin}}]
//!     %% span: checkpoint::snapshot > chain::overlays
//!     WS->>D: create a new, empty layer for each disk [takes {{chain::overlays}}]
//!     %% span: checkpoint::pause > machine::stop
//!     WS->>Q: pause the CPUs [takes {{machine::stop}}]
//!     %% span: checkpoint::pause > migration::snapshot
//!     WS->>Q: send new writes to the new layers, which leaves the old top layers unchanged [takes {{migration::snapshot}}]
//!     %% span: checkpoint::pause > migration::migrate
//!     Q->>D: write the device state to memory.bin [takes {{migration::migrate}}]
//!     %% span: checkpoint::pause > memory::save
//!     WS->>D: write the RAM pages that changed since the last save into a new layer [takes {{memory::save}}]
//!     %% span: checkpoint::pause > machine::cont
//!     WS->>Q: start the CPUs again [takes {{machine::cont}}]
//!     %% span: checkpoint::pause > machine::set_clock
//!     WS->>G: set the clock, which stood still while paused [takes {{machine::set_clock}}]
//!     %% span: checkpoint::snapshot > capabilities::after_resume
//!     WS->>G: resume each selected capability again [takes {{capabilities::after_resume}}]
//!     opt the RAM layers after the first hold more than it
//!         %% span: checkpoint::snapshot > memory::merge
//!         WS->>D: merge the RAM's layers into one [takes {{memory::merge}}]
//!     end
//!     %% span: checkpoint::snapshot > checkpoint::publish
//!     WS->>D: flush the saved disk layers, the RAM layers and memory.bin to disk [takes {{checkpoint::publish}}]
//!     %% span end: claim::lifecycle > claim::save
//!     WS->>FS: upload the save's files, then its manifest [takes {{checkpoint::publish -> end of claim::save}}]
//!     %% span: claim::lifecycle > workspace_lease::mark_ready
//!     WS->>DB: mark the workspace ready, pointing it at the save [takes {{workspace_lease::mark_ready}}]
//! ```
//!
//! Saving a running VM, after the requests that ask for it.
//!
//! ```mermaid
//! sequenceDiagram
//!     %% title: Saving a running VM
//!     participant WS as Workspace service
//!     participant DB as Database
//!     participant FS as File store
//!     participant D as Host disk files
//!     participant Q as QEMU
//!     participant G as Guest
//!     loop each request the running VM answers
//!         %% span: claim::lifecycle > claim::answer_running
//!         WS->>WS: take the next request [the whole request takes {{claim::answer_running}}]
//!         %% span: claim::answer_running > claim::answer
//!         WS->>G: run the request in the guest [takes {{claim::answer}}]
//!         opt the request, or the workspace's consistency, asks for a save
//!             %% span: claim::answer_running > claim::save
//!             WS->>WS: save the VM, holding this request and every earlier one [takes {{claim::save}}]
//!             %% span: checkpoint::snapshot > capabilities::before_snapshot
//!             WS->>G: prepare each selected capability for the snapshot while the guest still runs [takes {{capabilities::before_snapshot}}]
//!             %% span: checkpoint::snapshot > checkpoint::begin
//!             WS->>D: delete host disk files the running VM's disks no longer use, which no committed save needs [takes {{checkpoint::begin}}]
//!             %% span: checkpoint::snapshot > chain::overlays
//!             WS->>D: create a new, empty layer for each disk [takes {{chain::overlays}}]
//!             %% span: checkpoint::pause > machine::stop
//!             WS->>Q: pause the CPUs [takes {{machine::stop}}]
//!             %% span: checkpoint::pause > migration::snapshot
//!             WS->>Q: send new writes to the new layers, which leaves the old top layers unchanged [takes {{migration::snapshot}}]
//!             %% span: checkpoint::pause > migration::migrate
//!             Q->>D: write the device state to memory.bin [takes {{migration::migrate}}]
//!             %% span: checkpoint::pause > memory::save
//!             WS->>D: write the RAM pages that changed since the last save into a new layer [takes {{memory::save}}]
//!             %% span: checkpoint::pause > machine::cont
//!             WS->>Q: start the CPUs again [takes {{machine::cont}}]
//!             %% span: checkpoint::pause > machine::set_clock
//!             WS->>G: set the clock, which stood still while paused [takes {{machine::set_clock}}]
//!             %% span: checkpoint::snapshot > capabilities::after_resume
//!             WS->>G: resume each selected capability again [takes {{capabilities::after_resume}}]
//!             opt the RAM layers after the first hold more than it
//!                 %% span: checkpoint::snapshot > memory::merge
//!                 WS->>D: merge the RAM's layers into one [takes {{memory::merge}}]
//!             end
//!             %% span: checkpoint::snapshot > checkpoint::publish
//!             WS->>D: flush the saved disk layers, the RAM layers and memory.bin to disk [takes {{checkpoint::publish}}]
//!             %% span end: claim::answer_running > claim::save
//!             WS->>FS: upload the files the last save didn't have, then the save's manifest [takes {{checkpoint::publish -> end of claim::save}}]
//!         end
//!         %% span: claim::answer_running > workspace_lease::respond
//!         WS->>DB: record the answer, and point the workspace at the new save if there is one [takes {{workspace_lease::respond}}]
//!         opt a save was taken
//!             %% span: claim::answer_running > save::delete_replaced
//!             WS->>FS: delete the objects only the replaced save used, and its memory.bin on this host [takes {{save::delete_replaced}}]
//!         end
//!         %% span end: claim::lifecycle > claim::answer_running
//!         WS->>WS: done with the request
//!     end
//! ```
//!
//! Restoring a VM from a save taken while it ran, as after the holder before crashed.
//!
//! ```mermaid
//! sequenceDiagram
//!     %% title: Restoring from a save
//!     participant WS as Workspace service
//!     participant DB as Database
//!     participant FS as File store
//!     participant D as Host disk files
//!     participant Q as QEMU
//!     participant G as Guest
//!     %% span: claim::lifecycle > save::fetch
//!     WS->>FS: fetch the manifest of the save the workspace points at [takes {{save::fetch}}]
//!     %% span: claim::lifecycle > workspace_lease::rollback
//!     WS->>DB: roll back every answer the save doesn't hold, so those requests run again [takes {{workspace_lease::rollback}}]
//!     %% span: claim::lifecycle > claim::wake
//!     WS->>WS: restore the VM from the save [takes {{claim::wake}}]
//!     %% span: claim::wake > save::download
//!     WS->>FS: download the save's files this host doesn't have [takes {{save::download}}]
//!     %% span: qemu::restore > checkpoint::unpack
//!     WS->>D: add a new, empty layer on top of each saved disk, so the save's files stay unchanged [takes {{checkpoint::unpack}}]
//!     %% span: qemu::restore > memory::load
//!     WS->>D: write the save's RAM layers, in order, into fresh RAM for the guest [takes {{memory::load}}]
//!     %% span: qemu::restore > machine::launch
//!     WS->>Q: start QEMU paused, waiting to load the saved memory [takes {{machine::launch}}]
//!     %% span: machine::launch > capabilities::launch
//!     WS->>Q: first adding the devices of each capability the save selects to its command line [takes {{capabilities::launch}}]
//!     %% span: qemu::restore > migration::load
//!     WS->>Q: load the device state in memory.bin into QEMU and start the CPUs [takes {{migration::load}}]
//!     %% span: qemu::restore > capabilities::after_resume
//!     WS->>G: resume each selected capability with what it kept in the save [takes {{capabilities::after_resume}}]
//!     %% span: qemu::restore > machine::set_clock
//!     WS->>G: set the clock, which is still at the time of the save [takes {{machine::set_clock}}]
//!     %% span: claim::wake > qemu::wait_until_ready
//!     WS->>G: wait until the guest answers over SSH [takes {{qemu::wait_until_ready}}]
//!     %% span: claim::wake > workspace_lease::answered_after
//!     WS->>DB: read the requests answered after the save, of which the rollback left none [takes {{workspace_lease::answered_after}}]
//!     %% span end: claim::lifecycle > claim::wake
//!     WS->>WS: the VM runs again from the save, and the rolled-back requests are answered next
//! ```
//!
//! Hibernating a VM when its workspace goes idle. A deleted workspace takes the same hibernation,
//! then deletes every other object and its host directory.
//!
//! ```mermaid
//! sequenceDiagram
//!     %% title: Hibernating an idle VM
//!     participant WS as Workspace service
//!     participant DB as Database
//!     participant FS as File store
//!     participant D as Host disk files
//!     participant Q as QEMU
//!     participant G as Guest
//!     loop each time the workspace goes idle
//!         %% span: claim::lifecycle > claim::rest
//!         WS->>WS: no request came and no command ran for the idle timeout
//!         %% span: claim::rest > claim::hibernate
//!         WS->>WS: hibernate the VM [takes {{claim::hibernate}}]
//!         %% span: claim::hibernate > claim::save
//!         WS->>WS: take the save, holding every answered request [takes {{claim::save}}]
//!         %% span: checkpoint::snapshot > capabilities::before_snapshot
//!         WS->>G: prepare each selected capability for the snapshot while the guest still runs [takes {{capabilities::before_snapshot}}]
//!         %% span: hibernation::before_snapshot > hibernation::guest_sync
//!         WS->>G: last running sync in the guest over SSH, flushing its writes to disk [takes {{hibernation::guest_sync}}]
//!         %% span: hibernation::before_snapshot > hibernation::fsfreeze
//!         WS->>G: and freezing the filesystems, so nothing writes to the disks [takes {{hibernation::fsfreeze}}]
//!         %% span: checkpoint::snapshot > checkpoint::begin
//!         WS->>D: delete host disk files the running VM's disks no longer use, which no committed save needs [takes {{checkpoint::begin}}]
//!         %% span: checkpoint::snapshot > chain::overlays
//!         WS->>D: create a new, empty layer for each disk [takes {{chain::overlays}}]
//!         %% span: checkpoint::pause > machine::stop
//!         WS->>Q: pause the CPUs, which stay paused [takes {{machine::stop}}]
//!         %% span: checkpoint::pause > migration::snapshot
//!         WS->>Q: send new writes to the new layers, which leaves the old top layers unchanged [takes {{migration::snapshot}}]
//!         %% span: checkpoint::pause > migration::migrate
//!         Q->>D: write the device state to memory.bin [takes {{migration::migrate}}]
//!         %% span: checkpoint::pause > memory::save
//!         WS->>D: write the RAM pages that changed since the last save into a new layer [takes {{memory::save}}]
//!         opt the RAM layers after the first hold more than it
//!             %% span: checkpoint::snapshot > memory::merge
//!             WS->>D: merge the RAM's layers into one [takes {{memory::merge}}]
//!         end
//!         %% span: checkpoint::snapshot > checkpoint::publish
//!         WS->>D: flush the saved disk layers, the RAM layers and memory.bin to disk [takes {{checkpoint::publish}}]
//!         %% span: claim::save > qemu::kill
//!         WS->>Q: stop the QEMU process [takes {{qemu::kill}}]
//!         %% span: qemu::kill > capabilities::close
//!         WS->>Q: first closing each selected capability [takes {{capabilities::close}}]
//!         %% span: claim::save > chain::flatten
//!         WS->>D: merge each disk's saved layers into one file [takes {{chain::flatten}}]
//!         %% span: claim::save > checkpoint::publish
//!         WS->>D: flush the merged disks to disk [takes {{checkpoint::publish}}]
//!         %% span end: claim::hibernate > claim::save
//!         WS->>FS: upload the files the last save didn't have, then the save's manifest [takes {{chain::flatten -> end of claim::save}}]
//!         %% span: claim::hibernate > workspace_lease::set_checkpoint
//!         WS->>DB: point the workspace at the hibernation [takes {{workspace_lease::set_checkpoint}}]
//!         %% span: claim::rest > save::delete_replaced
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
//!     %% title: Waking a hibernated VM
//!     participant WS as Workspace service
//!     participant DB as Database
//!     participant FS as File store
//!     participant D as Host disk files
//!     participant Q as QEMU
//!     participant G as Guest
//!     %% span: claim::lifecycle > save::fetch
//!     WS->>FS: fetch the manifest of the save the workspace points at [takes {{save::fetch}}]
//!     %% span: claim::lifecycle > workspace_lease::rollback
//!     WS->>DB: roll back every answer the save doesn't hold, so those requests run again [takes {{workspace_lease::rollback}}]
//!     %% span: claim::lifecycle > claim::hibernated
//!     WS->>WS: take up the hibernation without starting the VM [takes {{claim::hibernated}}]
//!     %% span: claim::hibernated > save::download
//!     WS->>FS: download the hibernation's files this host doesn't have
//!     %% span: claim::hibernated > workspace_lease::answered_after
//!     WS->>DB: read the writes answered from the hibernation's disk since the save, as pending
//!     loop each request, until one needs the VM
//!         %% span: claim::lifecycle > claim::answer_offline
//!         WS->>D: look the request's path up on the hibernation's workspace disk with debugfs [takes {{claim::answer_offline}}]
//!         opt only a file read or write the guest is certain to answer the same way
//!             %% span: claim::answer_offline > workspace_lease::respond
//!             WS->>DB: record the answer, moving checkpoint_through past it without a new save [takes {{workspace_lease::respond}}]
//!         end
//!     end
//!     %% span: claim::lifecycle > claim::wake
//!     WS->>WS: the request needs the VM: restore it from the hibernation [takes {{claim::wake}}]
//!     %% span: claim::wake > save::download
//!     WS->>FS: download the save's files this host doesn't have, which by now is none
//!     %% span: qemu::restore > checkpoint::unpack
//!     WS->>D: add a new, empty layer on top of each saved disk, so the save's files stay unchanged [takes {{checkpoint::unpack}}]
//!     %% span: qemu::restore > memory::load
//!     WS->>D: write the save's RAM layers, in order, into fresh RAM for the guest [takes {{memory::load}}]
//!     %% span: qemu::restore > machine::launch
//!     WS->>Q: start QEMU paused, waiting to load the saved memory [takes {{machine::launch}}]
//!     %% span: machine::launch > capabilities::launch
//!     WS->>Q: first adding the devices of each capability the save selects to its command line [takes {{capabilities::launch}}]
//!     %% span: qemu::restore > migration::load
//!     WS->>Q: load the device state in memory.bin into QEMU and start the CPUs [takes {{migration::load}}]
//!     %% span: qemu::restore > capabilities::after_resume
//!     WS->>G: resume each selected capability with what it kept in the save [takes {{capabilities::after_resume}}]
//!     %% span: hibernation::after_resume > hibernation::thaw
//!     WS->>G: first unfreezing the filesystems the hibernation froze [takes {{hibernation::thaw}}]
//!     %% span: qemu::restore > machine::set_clock
//!     WS->>G: set the clock, which is still at the time of the save [takes {{machine::set_clock}}]
//!     %% span: claim::wake > qemu::wait_until_ready
//!     WS->>G: wait until the guest answers over SSH [takes {{qemu::wait_until_ready}}]
//!     %% span: claim::wake > workspace_lease::answered_after
//!     WS->>DB: read the requests answered from the hibernation's disk since the save
//!     loop each write answered from the hibernation's disk, in order
//!         %% span: claim::wake > files::write_file
//!         WS->>G: write the file again through the guest, panicking if the answer differs from the one given [takes {{files::write_file}}]
//!     end
//!     %% span end: claim::lifecycle > claim::wake
//!     WS->>WS: the VM runs again, holding every answered request, and answers the request that woke it
//! ```

use std::time::{Duration, Instant};

use anyhow::{Result, bail};
use serde_json::Value;
use tracing::{Instrument, info_span, instrument};

use super::{
    WorkspaceArgs, files,
    offline::{self, PendingWrites},
    remove_directory,
    runner::Runner,
    save::{Save, Saves},
};
use crate::{
    capabilities::{CapabilityHandles, CapabilityProvider},
    database::{Database, SequenceIndex, Signal, WorkspaceEvent, WorkspaceLease, WorkspaceState},
    file_store::{FileStore, ObjectKey},
    harness::contract::{Request, Response},
    timing::WORKSPACE_SETUP_LIMIT,
    tools::{WorkspaceMetadata, WorkspaceRequest, WorkspaceResult, WorkspaceTool},
    vm::{
        GUEST_WORKSPACE, Usage,
        qemu::{ImageMetadata, Manifest, Qemu, Recipe, SnapshotPurpose, VmImageCache},
        quote,
    },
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
