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
/// tells it each event through one of its methods, which gives the effects, if
/// it has any, that the capability then makes, in order.
#[derive(Clone, Default, Serialize, Deserialize)]
pub struct Turns {
    phase: TurnPhase,
    /// The last of the session's requests read, or 0 before the first.
    cursor: i64,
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
    /// The agent's turn ended and the checkpoint that shuts the VM down was
    /// requested. The VM is on until a completed checkpoint holds it shut
    /// down.
    ShuttingDown,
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
            TurnPhase::Booting { .. } | TurnPhase::ShuttingDown => None,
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
                self.phase = TurnPhase::Booting { steer: text };

                vec![
                    TurnEffect::RequestCheckpoint(VmStateChange::Boot),
                    TurnEffect::TellWorkspace(TurnEvent::Started),
                ]
            }
            (TurnPhase::Shutdown, UserMessage::Interrupt) => Vec::new(),
            (TurnPhase::Running, message) => {
                let steer = matches!(message, UserMessage::Steer { .. });
                let mut effects = vec![TurnEffect::GiveAgent(message)];
                if steer {
                    effects.push(TurnEffect::RequestCheckpoint(VmStateChange::None));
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
    /// interrupted. The VM is shut down in a checkpoint, and the workspace is
    /// told.
    pub fn on_turn_ended(&mut self) -> Vec<TurnEffect> {
        assert!(
            matches!(self.phase, TurnPhase::Running),
            "A turn ends only while running, not while {:?}",
            self.phase
        );
        self.phase = TurnPhase::ShuttingDown;

        vec![
            TurnEffect::RequestCheckpoint(VmStateChange::Shutdown),
            TurnEffect::TellWorkspace(TurnEvent::Ended),
        ]
    }

    /// Any checkpoint committed, not only one requested here, and it holds the
    /// VM shut down if `vm_shut_down`. That's when a shutting down agent is
    /// shut down. The boot or shutdown an agent waits for isn't requested
    /// again, since [`machine::Control::request_checkpoint`] loses none.
    pub fn on_checkpoint_complete(&mut self, vm_shut_down: bool) {
        if matches!(self.phase, TurnPhase::ShuttingDown) && vm_shut_down {
            self.phase = TurnPhase::Shutdown;
        }
    }
}
