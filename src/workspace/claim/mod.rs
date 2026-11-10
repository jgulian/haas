//! How one claimed workspace runs: taking its lease, booting or restoring its VM, handing each
//! request to the capability it names without waiting, and taking its part in coordinated
//! checkpoints and restores. Its VM is online, running, or offline, only a save. It goes online or
//! offline only at a restore, and outside claim the two look the same.
//!
//! Gap: a checkpoint waits for running requests to finish or reach their deadlines.

#[cfg(test)]
mod tests;

use std::{future, mem, pin::pin, time::SystemTime};

use futures_util::{StreamExt, stream::FuturesUnordered};

use super::{
    capabilities::{Capabilities, Handled},
    save::Saves,
};
use crate::{
    coordinator::{
        checkpoint::{Ask, CheckpointId, Checkpoints, LocalCheckpoint, Signal},
        leasing::{Leasing, WorkspaceId},
        messages::{Messages, Request},
        transport::Transport,
    },
    domain::{Domain, Fault, QemuVm, SaveManifest},
};

/// How a claim ended.
#[derive(Debug, PartialEq)]
pub(super) enum Ended {
    /// Another worker took the lease first.
    NotTaken,
    /// The lease was lost, so the VM was killed without saving.
    LeaseLost,
    /// A checkpoint with a freeze committed.
    Frozen,
}

/// A workspace's part of a recovery line, besides its channels and clock.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct WorkspaceState<S> {
    pub(super) save: S,
    /// Whether a restore brings the VM back online.
    pub(super) online: bool,
    /// Requests to hand over again once the VM is back.
    pub(super) retry: Vec<Request>,
}

/// Takes the workspace's lease and runs it until it's frozen or the lease is lost. Whatever ends
/// it, the VM is killed.
pub(super) async fn run(
    workspace: WorkspaceId,
    leasing: &impl Leasing,
    messages: &impl Messages,
    checkpoints: &impl Checkpoints<WorkspaceState<SaveManifest>>,
    transport: &impl Transport,
    saves: &impl Saves<SaveManifest>,
    capabilities: &impl Capabilities,
) -> Ended {
    let Some(lease) = leasing.take(workspace).await else {
        return Ended::NotTaken;
    };
    let mut claim = Claim {
        vm: Vm::None,
        boot: false,
        retry: Vec::new(),
        faulted: false,
    };

    let ended = async {
        let mut lost = pin!(leasing.lost(&lease));
        if !lease.workspace.recovery_line {
            unimplemented!(
                "booting: claim has no directory to fetch the source into, nor a way to make the \
                 VmFiles QemuVm::boot takes"
            );
        }

        let mut in_flight = FuturesUnordered::new();
        let mut phase = Phase::Running;
        loop {
            tokio::select! {
                () = &mut lost => return Ended::LeaseLost,
                request = messages.next(), if phase == Phase::Running && !claim.faulted => {
                    in_flight.push(hand_over(capabilities, messages, request));
                }
                Some((request, handled)) = in_flight.next() => {
                    claim.handled(request, handled, checkpoints).await;
                    if let Phase::Draining(checkpoint) = phase
                        && in_flight.is_empty()
                    {
                        claim.local_checkpoint(checkpoint, transport, saves).await;
                        phase = Phase::Committing;
                    }
                }
                signal = checkpoints.next() => match signal {
                    Signal::Checkpoint(checkpoint) => {
                        assert!(phase == Phase::Running, "A checkpoint starts while the workspace runs");
                        if in_flight.is_empty() {
                            claim.local_checkpoint(checkpoint, transport, saves).await;
                            phase = Phase::Committing;
                        } else {
                            phase = Phase::Draining(checkpoint);
                        }
                    }
                    Signal::Resume(at) => {
                        claim.resume(at).await;
                        match phase {
                            Phase::Committing => transport.release().await,
                            Phase::Loading => {
                                transport.resend().await;
                                for request in mem::take(&mut claim.retry) {
                                    in_flight.push(hand_over(capabilities, messages, request));
                                }
                            }
                            Phase::Running | Phase::Draining(_) => {
                                panic!("Resume comes only after a local checkpoint or a restore")
                            }
                        }
                        phase = Phase::Running;
                    }
                    Signal::Frozen => {
                        assert!(phase == Phase::Committing, "A freeze commits a local checkpoint");
                        return Ended::Frozen;
                    }
                    Signal::Restore(local) => {
                        in_flight.clear();
                        claim.restore(local, transport, saves, checkpoints).await;
                        phase = Phase::Loading;
                    }
                    Signal::Delete(checkpoint) => {
                        saves.delete_up_to(checkpoint).await;
                        unimplemented!("deleting host files: QemuVm has no way to remove them");
                    }
                },
                _ = claim.exited(), if !claim.faulted => claim.guest_failed(checkpoints).await,
            }
        }
    }
    .await;

    claim.stop().await;
    ended
}

/// Where a claim is in coordinated checkpoints and restores.
#[derive(Clone, Copy, PartialEq)]
enum Phase {
    Running,
    /// Waiting for running requests before taking this local checkpoint.
    Draining(CheckpointId),
    /// Its local checkpoint is taken, and the VM stays paused until the coordinator says.
    Committing,
    /// Restored, and paused until every participant has loaded.
    Loading,
}

/// What a claim keeps between its inputs.
struct Claim {
    vm: Vm,
    /// A capability asked to boot the VM, so the next restore brings it online.
    boot: bool,
    /// Requests to hand over again once the VM is back.
    retry: Vec<Request>,
    /// A guest failure already asked for a freeze.
    faulted: bool,
}

/// Where the workspace's VM is.
enum Vm {
    /// Before its first boot or restore.
    None,
    Online(QemuVm),
    /// Only its save.
    Offline(SaveManifest),
}

impl Claim {
    /// Resolves if the online guest stops on its own.
    async fn exited(&mut self) -> Fault {
        match &mut self.vm {
            Vm::Online(vm) => vm.exited().await,
            Vm::None | Vm::Offline(_) => future::pending().await,
        }
    }

    async fn handled(
        &mut self,
        request: Request,
        handled: Handled,
        checkpoints: &impl Checkpoints<WorkspaceState<SaveManifest>>,
    ) {
        match handled {
            Handled::Answered => {}
            Handled::Boot => {
                self.boot = true;
                self.retry.push(request);
                checkpoints.ask(Ask::Restart).await;
            }
            Handled::GuestFaulted => self.guest_failed(checkpoints).await,
        }
    }

    /// Asks for a freeze, once.
    async fn guest_failed(&mut self, checkpoints: &impl Checkpoints<WorkspaceState<SaveManifest>>) {
        if !self.faulted {
            self.faulted = true;
            checkpoints.ask(Ask::Freeze).await;
        }
    }

    /// Pauses the VM and uploads its save.
    async fn local_checkpoint(
        &mut self,
        checkpoint: CheckpointId,
        transport: &impl Transport,
        saves: &impl Saves<SaveManifest>,
    ) {
        transport.hold_back().await;
        match &mut self.vm {
            Vm::Online(vm) => {
                let Ok(save) = vm.checkpoint_and_pause().await else {
                    unimplemented!("what claim does when QemuVm::checkpoint_and_pause fails");
                };
                saves.upload(&save, checkpoint).await;
            }
            Vm::Offline(save) => saves.upload(save, checkpoint).await,
            Vm::None => panic!("A claim takes a local checkpoint only after booting or restoring"),
        }
        unimplemented!(
            "checkpoint done: nothing says where claim gets the guest clock at the pause"
        );
    }

    /// Resumes the paused VM at `at`.
    async fn resume(&mut self, at: SystemTime) {
        match &mut self.vm {
            Vm::Online(vm) => {
                if vm.resume(at).await.is_err() {
                    unimplemented!("what claim does when QemuVm::resume fails");
                }
            }
            Vm::Offline(_) => {}
            Vm::None => panic!("Resume comes only after a boot or a restore"),
        }
    }

    /// Kills any running VM, and loads the local checkpoint, online or offline as it says.
    async fn restore(
        &mut self,
        local: LocalCheckpoint<WorkspaceState<SaveManifest>>,
        transport: &impl Transport,
        saves: &impl Saves<SaveManifest>,
        checkpoints: &impl Checkpoints<WorkspaceState<SaveManifest>>,
    ) {
        self.stop().await;
        let LocalCheckpoint {
            participant,
            positions,
            ..
        } = local;
        if participant.online {
            saves.fetch(&participant.save).await;
            unimplemented!(
                "restoring online: claim has no way to make the VmFiles QemuVm::restore takes"
            );
        }
        self.vm = Vm::Offline(participant.save);
        self.boot = false;
        self.retry = participant.retry;
        self.faulted = false;

        transport.start_from(&positions).await;
        checkpoints.loaded().await;
    }

    async fn stop(&mut self) {
        if let Vm::Online(vm) = mem::replace(&mut self.vm, Vm::None) {
            vm.kill().await;
        }
    }
}

/// Hands a request to the capability it names, and waits for what came of it.
async fn hand_over(
    capabilities: &impl Capabilities,
    messages: &impl Messages,
    request: Request,
) -> (Request, Handled) {
    let handled = capabilities.handle(request.clone(), messages).await;
    (request, handled)
}
