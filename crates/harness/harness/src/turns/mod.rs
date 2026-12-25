#[cfg(test)]
mod tests;

mod turn_event;

use serde::{Deserialize, Serialize};

pub use self::turn_event::TurnEvent;
use crate::UserMessage;
use crate::database::SendMessageRequest;
use machine::VmStateChange;

/// Where a session's agent is in its turns: the state machine that decides when
/// the agent's VM is on, and which user messages the agent is given. The VM is
/// booted for a steer, and shut down when the turn ends.
///
/// It's plain data that the capability running the agent saves. The capability
/// tells it each event through one of its methods, which gives the effects the
/// capability then makes, in order.
#[derive(Clone, Default, Serialize, Deserialize)]
pub struct Turns {
    phase: TurnPhase,
    /// The last of the session's requests read, or 0 before the first.
    cursor: i64,
    /// Whether a checkpoint requested here is outstanding: from the request
    /// until the next checkpoint completes. One request is made at a time,
    /// since [`machine::Machine::run`] forwards only the first request of a
    /// run.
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
    /// The VM is on, and the agent is in a turn.
    Running,
    /// The agent's turn ended, and the VM is on until a completed checkpoint
    /// holds it shut down. `requested` once the checkpoint that shuts it
    /// down was requested, which waits for an outstanding checkpoint first.
    ShuttingDown { requested: bool },
}

/// What the capability running the agent does for an event.
#[derive(Debug, PartialEq)]
pub enum TurnEffect {
    /// Request a checkpoint, not frozen, that makes this change to the VM.
    RequestCheckpoint(VmStateChange),
    /// Tell the agent's workspace this.
    TellWorkspace(TurnEvent),
    /// Give the agent this user message.
    GiveAgent(UserMessage),
}

impl Turns {
    /// The request to read the next one after, for
    /// [`crate::UserMessageReader::read_after`]: the last one read, or `None`
    /// while none is read, which is while the VM is booting or shutting down.
    pub fn reading_after(&self) -> Option<i64> {
        match self.phase {
            TurnPhase::Shutdown | TurnPhase::Running => Some(self.cursor),
            TurnPhase::Booting { .. } | TurnPhase::ShuttingDown { .. } => None,
        }
    }

    /// Reads `request` and moves the cursor to it, unless no request is read
    /// now or it was already read, which a restore can pass on twice. A request
    /// after the cursor is the next one, since it was the first after the
    /// cursor when the reader read it, and the cursor only grows. A steer boots
    /// a shut down VM, or joins the running turn with a checkpoint that records
    /// it.
    pub fn on_request(&mut self, request: SendMessageRequest) -> Vec<TurnEffect> {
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
                    "A shut down agent has no checkpoint request outstanding"
                );
                self.phase = TurnPhase::Booting { steer: text };

                vec![
                    self.request_checkpoint(VmStateChange::Boot),
                    TurnEffect::TellWorkspace(TurnEvent::Started),
                ]
            }
            (TurnPhase::Shutdown, UserMessage::Interrupt) => Vec::new(),
            (TurnPhase::Running, message) => {
                let steer = matches!(message, UserMessage::Steer { .. });
                let mut effects = vec![TurnEffect::GiveAgent(message)];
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

    /// The agent can be given user messages, which it can once after each boot.
    /// It's given the steer its VM was booted for, which runs the turn. A shut
    /// down agent has none: something else booted its VM, as a test does.
    pub fn on_agent_ready(&mut self) -> Vec<TurnEffect> {
        match &self.phase {
            TurnPhase::Booting { steer } => {
                let message = UserMessage::Steer {
                    text: steer.clone(),
                };
                self.phase = TurnPhase::Running;

                vec![TurnEffect::GiveAgent(message)]
            }
            TurnPhase::Shutdown => Vec::new(),
            phase => panic!("An agent is ready only after a boot, not while {phase:?}"),
        }
    }

    /// The agent has no turn running any more, whether it finished or was
    /// interrupted. The VM is shut down: the checkpoint is requested now, or
    /// once an outstanding one completes.
    pub fn on_turn_ended(&mut self) -> Vec<TurnEffect> {
        assert!(
            matches!(self.phase, TurnPhase::Running),
            "A turn ends only while running, not while {:?}",
            self.phase
        );
        if self.checkpoint_requested {
            self.phase = TurnPhase::ShuttingDown { requested: false };

            return Vec::new();
        }

        self.request_shutdown(false)
    }

    /// Any checkpoint committed, not only one requested here, and it holds the
    /// VM shut down if `vm_shut_down`. A shutting down agent is shut down once
    /// a checkpoint holds the VM shut down. Otherwise a boot or shutdown it
    /// waits for that the checkpoint didn't make is requested again, since its
    /// request may be gone: a restored agent's went with the machine it was
    /// made on, and the machine forwards only the first request of a run.
    pub fn on_checkpoint_complete(&mut self, vm_shut_down: bool) -> Vec<TurnEffect> {
        self.checkpoint_requested = false;
        match self.phase {
            TurnPhase::Booting { .. } if vm_shut_down => {
                vec![self.request_checkpoint(VmStateChange::Boot)]
            }
            TurnPhase::ShuttingDown { .. } if vm_shut_down => {
                self.phase = TurnPhase::Shutdown;

                Vec::new()
            }
            TurnPhase::ShuttingDown { requested } => self.request_shutdown(requested),
            TurnPhase::Shutdown | TurnPhase::Booting { .. } | TurnPhase::Running => Vec::new(),
        }
    }

    /// Requests the checkpoint that shuts the VM down, and tells the workspace
    /// the turn ended unless it was `requested` before.
    fn request_shutdown(&mut self, requested: bool) -> Vec<TurnEffect> {
        self.phase = TurnPhase::ShuttingDown { requested: true };
        let mut effects = vec![self.request_checkpoint(VmStateChange::Shutdown)];
        if !requested {
            effects.push(TurnEffect::TellWorkspace(TurnEvent::Ended));
        }

        effects
    }

    /// Requests a checkpoint that makes `change`, which is outstanding until
    /// the next checkpoint completes.
    fn request_checkpoint(&mut self, change: VmStateChange) -> TurnEffect {
        self.checkpoint_requested = true;

        TurnEffect::RequestCheckpoint(change)
    }
}
