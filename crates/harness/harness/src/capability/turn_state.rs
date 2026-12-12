#[cfg(test)]
mod tests;

use std::mem;

use serde::{Deserialize, Serialize};

use super::agent_event::AgentEvent;
use super::turn_event::TurnEvent;
use crate::UserMessage;
use crate::database::SendMessageRequest;
use machine::{CapabilityAddress, VmStateChange};
use open_responses::Item;

/// Where a [`super::HarnessCapability`] is in its agent's turns: the state
/// machine `SPEC.md` describes, saved as one value with the cursor, the history
/// count and whether a checkpoint request is outstanding. Only
/// [`TurnState::on_event`] changes it.
#[derive(Clone, Default, Serialize, Deserialize)]
pub(super) struct TurnState {
    /// Which of `SPEC.md`'s states the harness is in.
    phase: TurnPhase,
    /// The last of the session's requests read, or 0 before the first.
    cursor: i64,
    /// How many of the agent's history entries have been added to the database.
    history_length: i64,
    /// Whether a checkpoint the harness requested is outstanding: from the
    /// request until the next checkpoint completes. The harness makes one
    /// request at a time, since [`machine::Machine::run`] forwards only the
    /// first request of a run.
    checkpoint_requested: bool,
}

/// Where the agent's turn is, and so its VM.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
enum TurnPhase {
    /// The VM is off and no turn is running.
    #[default]
    Shutdown,
    /// A checkpoint that boots the VM was requested for the steer whose text is
    /// `steer`, which the agent is given once it's ready.
    Booting { steer: String },
    /// The VM is on, and the agent's capability `agent` is in a turn.
    Running { agent: CapabilityAddress },
    /// The agent's turn ended, and the VM is on until a completed checkpoint
    /// holds it shut down. `requested` once the checkpoint that shuts it
    /// down was requested, which waits for an outstanding checkpoint first.
    ShuttingDown { requested: bool },
}

/// What happens to a harness: one event of `SPEC.md`'s action table.
pub(super) enum HarnessEvent {
    /// The harness's request reader passed on `request`, which was the first
    /// after the cursor when it read it.
    Request(SendMessageRequest),
    /// The agent's capability `agent` sent `event`.
    Agent {
        agent: CapabilityAddress,
        event: AgentEvent,
    },
    /// Checkpoint `checkpoint` committed, and it holds the VM shut down if
    /// `vm_shut_down`.
    CheckpointComplete { checkpoint: i64, vm_shut_down: bool },
}

/// What a harness does for an event.
#[derive(Debug, PartialEq)]
pub(super) enum HarnessEffect {
    /// Request a checkpoint, not frozen, that makes this change to the VM.
    RequestCheckpoint(VmStateChange),
    /// Tell each of the configuration's turn listeners this.
    TellTurnListeners(TurnEvent),
    /// Give the agent's capability `agent` the user message `message`.
    GiveAgent {
        agent: CapabilityAddress,
        message: UserMessage,
    },
    /// Add these items after the agent's history entries in the database, not
    /// committed yet.
    AddHistoryEntries(Vec<Item>),
    /// Commit the agent's history with `checkpoint`, as
    /// [`crate::database::commit_history_entries`] does. It ends where it did
    /// when `checkpoint` saved the harness, since no event comes in between.
    CommitHistoryEntries { checkpoint: i64 },
}

impl TurnState {
    /// The request the harness reads the next one after: its cursor, or `None`
    /// while it reads none, which is while the VM is booting or shutting
    /// down.
    pub(super) fn reading_after(&self) -> Option<i64> {
        match self.phase {
            TurnPhase::Shutdown | TurnPhase::Running { .. } => Some(self.cursor),
            TurnPhase::Booting { .. } | TurnPhase::ShuttingDown { .. } => None,
        }
    }

    /// Takes `event` as its row of `SPEC.md`'s action table, and gives the
    /// effects to make, in order.
    pub(super) fn on_event(&mut self, event: HarnessEvent) -> Vec<HarnessEffect> {
        match event {
            HarnessEvent::Request(request) => self.read(request),
            HarnessEvent::Agent {
                agent,
                event: AgentEvent::Ready,
            } => self.agent_ready(agent),
            HarnessEvent::Agent {
                event: AgentEvent::TurnEnded { history },
                ..
            } => self.turn_ended(history),
            HarnessEvent::CheckpointComplete {
                checkpoint,
                vm_shut_down,
            } => self.checkpoint_complete(checkpoint, vm_shut_down),
        }
    }

    /// Reads `request` and moves the cursor to it, unless the harness reads no
    /// request now or already read it, which a restore can pass on twice. A
    /// request after the cursor is the next one, since it was the first
    /// after the cursor when the reader read it, and the cursor only grows.
    /// A steer boots a shut down VM, or joins the running turn with a
    /// checkpoint that records it.
    fn read(&mut self, request: SendMessageRequest) -> Vec<HarnessEffect> {
        if self
            .reading_after()
            .is_none_or(|cursor| request.id <= cursor)
        {
            return Vec::new();
        }
        self.cursor = request.id;

        match (&self.phase, request.message) {
            (TurnPhase::Shutdown, UserMessage::Steer { text }) => {
                assert!(
                    !self.checkpoint_requested,
                    "A shut down harness has no checkpoint request outstanding"
                );
                self.phase = TurnPhase::Booting { steer: text };

                vec![
                    self.request_checkpoint(VmStateChange::Boot),
                    HarnessEffect::TellTurnListeners(TurnEvent::Started),
                ]
            }
            (TurnPhase::Shutdown, UserMessage::Interrupt) => Vec::new(),
            (TurnPhase::Running { agent }, message) => {
                let steer = matches!(message, UserMessage::Steer { .. });
                let mut effects = vec![HarnessEffect::GiveAgent {
                    agent: agent.clone(),
                    message,
                }];
                if steer && !self.checkpoint_requested {
                    effects.push(self.request_checkpoint(VmStateChange::None));
                }

                effects
            }
            (phase, _) => {
                unreachable!("A request is read only shut down or running, not {phase:?}")
            }
        }
    }

    /// Gives a booting harness's steer to its agent, which is ready, and runs
    /// the turn. A shut down harness ignores it: something else booted its
    /// VM, as a test does, and it has no steer to give.
    fn agent_ready(&mut self, agent: CapabilityAddress) -> Vec<HarnessEffect> {
        match &self.phase {
            TurnPhase::Booting { steer } => {
                let message = UserMessage::Steer {
                    text: steer.clone(),
                };
                self.phase = TurnPhase::Running {
                    agent: agent.clone(),
                };

                vec![HarnessEffect::GiveAgent { agent, message }]
            }
            TurnPhase::Shutdown => Vec::new(),
            phase => panic!("An agent is ready only after a boot, not while {phase:?}"),
        }
    }

    /// Adds the entries of `history`, all of the agent's, that aren't in the
    /// database yet, and shuts the VM down: the checkpoint is requested
    /// now, or once an outstanding one completes.
    fn turn_ended(&mut self, history: Vec<Item>) -> Vec<HarnessEffect> {
        assert!(
            matches!(self.phase, TurnPhase::Running { .. }),
            "A turn ends only while running, not while {:?}: a turn that ends as a steer reaches \
             the agent isn't handled",
            self.phase
        );
        let added = mem::replace(&mut self.history_length, history.len() as i64);
        let mut effects = vec![HarnessEffect::AddHistoryEntries(
            history.into_iter().skip(added as usize).collect(),
        )];
        if self.checkpoint_requested {
            self.phase = TurnPhase::ShuttingDown { requested: false };
        } else {
            effects.extend(self.request_shutdown(false));
        }

        effects
    }

    /// Commits the history entries the harness had added when `checkpoint`, any
    /// committed checkpoint and not only one it requested, saved it. A
    /// shutting down harness is shut down once a checkpoint holds the VM
    /// shut down. Otherwise a boot or shutdown it waits for that
    /// the checkpoint didn't make is requested again, since its request may be
    /// gone: a restored harness's went with the machine it was made on, and
    /// the machine forwards only the first request of a run.
    fn checkpoint_complete(&mut self, checkpoint: i64, vm_shut_down: bool) -> Vec<HarnessEffect> {
        self.checkpoint_requested = false;
        let mut effects = vec![HarnessEffect::CommitHistoryEntries { checkpoint }];
        match self.phase {
            TurnPhase::Booting { .. } if vm_shut_down => {
                effects.push(self.request_checkpoint(VmStateChange::Boot));
            }
            TurnPhase::ShuttingDown { .. } if vm_shut_down => self.phase = TurnPhase::Shutdown,
            TurnPhase::ShuttingDown { requested } => {
                effects.extend(self.request_shutdown(requested))
            }
            TurnPhase::Shutdown | TurnPhase::Booting { .. } | TurnPhase::Running { .. } => {}
        }

        effects
    }

    /// Requests the checkpoint that shuts the VM down, and tells the turn
    /// listeners the turn ended unless it was `requested` before.
    fn request_shutdown(&mut self, requested: bool) -> Vec<HarnessEffect> {
        self.phase = TurnPhase::ShuttingDown { requested: true };
        let mut effects = vec![self.request_checkpoint(VmStateChange::Shutdown)];
        if !requested {
            effects.push(HarnessEffect::TellTurnListeners(TurnEvent::Ended));
        }

        effects
    }

    /// Requests a checkpoint that makes `change`, which is outstanding until
    /// the next checkpoint completes.
    fn request_checkpoint(&mut self, change: VmStateChange) -> HarnessEffect {
        self.checkpoint_requested = true;

        HarnessEffect::RequestCheckpoint(change)
    }
}
