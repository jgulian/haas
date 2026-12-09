use std::collections::VecDeque;
use std::mem;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::client::{Client, Incoming, Request, read_result};
use super::messages::{ServerMessage, ThreadReadResponse, ThreadStarted};
use super::translation::CodexModelTranslator;
use domain::Fault;
use harness::{AgentEvent, HarnessCapability, UserMessage};
use machine::{Capability, CapabilityAddress, Control, MessageTarget};

/// The host's side of the agent's Codex session: its thread, the [`Client`] of
/// the app server in the guest, and the turn running there. It's driven by
/// events, one at a time, and never waits for the guest within one, so the
/// capability's hooks can hand it each event as it comes. It's plain data,
/// saved whole between events, so it matches the guest's app server in any
/// checkpoint.
#[derive(Clone, Default, Serialize, Deserialize)]
pub(super) struct Session {
    /// The Codex thread the agent works in, which the first boot starts.
    thread: Option<String>,
    /// The client of the app server the last boot launched.
    client: Client,
    /// Where the agent is in its turns.
    phase: Phase,
    /// The user messages the turn hasn't taken yet, oldest first.
    waiting: VecDeque<UserMessage>,
    /// The steers the turn refused because it was ending, in the order they
    /// were sent. They go before the waiting messages once it has ended.
    refused: Vec<String>,
}

/// Where the agent is in its turns.
#[derive(Clone, Default, Serialize, Deserialize)]
enum Phase {
    /// The app server is starting, from a boot until its thread is open. The
    /// agent is in it before its first boot too.
    #[default]
    Opening,
    /// No turn is running.
    Idle,
    /// A turn was started and hasn't begun running.
    Starting,
    /// Turn `turn` is running and takes steers and interrupts.
    Running { turn: String },
    /// Turn `turn` is running and takes no more user messages: it was
    /// interrupted, or it refused a steer because it was ending.
    Stopping { turn: String },
    /// The turn ended, and a steer sent to it is unanswered.
    Ending,
    /// The turn ended, and the thread's turns are being read.
    Reading,
}

impl Session {
    /// Starts the client on the app server a boot just launched: the client
    /// starts over, since the app server is a new process, and initializes
    /// it. The thread is opened when it's initialized.
    pub(super) fn on_boot(&mut self, control: &Control) {
        self.client = Client::default();
        self.phase = Phase::Opening;
        self.client.initialize(control);
    }

    /// Takes a user message from the harness. It's handed to the turn now if
    /// the turn takes messages, and after the messages that came before it.
    pub(super) fn on_user_message(&mut self, control: &Control, message: UserMessage) {
        self.waiting.push_back(message);
        self.hand_over_waiting(control);
    }

    /// Takes one JSON-RPC message from the app server, read by
    /// [`Client::on_message`].
    pub(super) fn on_app_server_message(
        &mut self,
        control: &Control,
        model: &str,
        message: Value,
    ) -> Result<(), Fault> {
        match self.client.on_message(control, message)? {
            Incoming::Answer { request, result } => self.on_answer(control, model, request, result),
            Incoming::Notification(notification) => {
                self.on_notification(control, notification);

                Ok(())
            }
        }
    }

    /// Moves on when the app server answers `request`. An opened thread makes
    /// the agent ready, and a steer the turn refused waits for the next
    /// turn. Once the ended turn's steers are answered and the thread's
    /// turns are read, the waiting messages are handed over; if none starts
    /// a turn, the agent tells the harness its turn ended, with all its
    /// history.
    fn on_answer(
        &mut self,
        control: &Control,
        model: &str,
        request: Request,
        result: Result<Value, Fault>,
    ) -> Result<(), Fault> {
        match request {
            Request::Initialize => {
                result?;
                match &self.thread {
                    Some(thread) => self.client.resume_thread(control, thread),
                    None => self.client.start_thread(control, model),
                }
            }
            Request::StartThread => {
                let started: ThreadStarted = read_result(result?)?;
                self.thread = Some(started.thread.id);
                self.become_ready(control);
            }
            Request::ResumeThread => {
                result?;
                self.become_ready(control);
            }
            Request::StartTurn => {
                result?;
            }
            Request::SteerTurn { text } => {
                if result.is_err() {
                    self.refused.push(text);
                    self.phase = match mem::take(&mut self.phase) {
                        Phase::Running { turn } => Phase::Stopping { turn },
                        phase => phase,
                    };
                }
                self.read_turns_once_steers_answered(control);
            }
            Request::InterruptTurn => {}
            Request::ReadTurns => {
                let response: ThreadReadResponse = read_result(result?)?;
                self.phase = Phase::Idle;
                for text in self.refused.drain(..).rev() {
                    self.waiting.push_front(UserMessage::Steer { text });
                }
                self.hand_over_waiting(control);
                if matches!(self.phase, Phase::Idle) {
                    let history = response.into_history();
                    tell_harness(control, AgentEvent::TurnEnded { history });
                }
            }
        }

        Ok(())
    }

    /// Follows the turn the agent started: it runs from `turn/started`, and
    /// ends at `turn/completed`, whether it finished or was interrupted.
    fn on_notification(&mut self, control: &Control, notification: ServerMessage) {
        match notification {
            ServerMessage::TurnStarted { params } => {
                if matches!(self.phase, Phase::Starting) {
                    self.phase = Phase::Running {
                        turn: params.turn.id,
                    };
                    self.hand_over_waiting(control);
                }
            }
            ServerMessage::TurnCompleted => {
                if matches!(
                    self.phase,
                    Phase::Starting | Phase::Running { .. } | Phase::Stopping { .. }
                ) {
                    self.phase = Phase::Ending;
                    self.read_turns_once_steers_answered(control);
                }
            }
            ServerMessage::Unhandled => {}
        }
    }

    /// Makes the agent, whose thread is open, ready: the harness is told, and
    /// the messages that waited for the thread are handed over.
    fn become_ready(&mut self, control: &Control) {
        self.phase = Phase::Idle;
        tell_harness(control, AgentEvent::Ready);
        self.hand_over_waiting(control);
    }

    /// Hands the waiting messages, oldest first, to the turn for as long as it
    /// takes them. An idle agent starts a turn with a steer and drops an
    /// interrupt. A running turn is steered or interrupted. Interrupting
    /// waits for `turn/started`, before which Codex has no turn to
    /// interrupt.
    fn hand_over_waiting(&mut self, control: &Control) {
        while matches!(self.phase, Phase::Idle | Phase::Running { .. })
            && let Some(message) = self.waiting.pop_front()
        {
            let thread = self
                .thread
                .as_deref()
                .expect("An idle or running agent has a thread");
            match (self.phase.clone(), message) {
                (Phase::Idle, UserMessage::Steer { text }) => {
                    self.client.start_turn(control, thread, &text);
                    self.phase = Phase::Starting;
                }
                (Phase::Idle, UserMessage::Interrupt) => {}
                (Phase::Running { turn }, UserMessage::Steer { text }) => {
                    self.client.steer_turn(control, thread, &turn, &text);
                }
                (Phase::Running { turn }, UserMessage::Interrupt) => {
                    self.client.interrupt_turn(control, thread, &turn);
                    self.phase = Phase::Stopping { turn };
                }
                _ => unreachable!("Only an idle agent or a running turn takes messages"),
            }
        }
    }

    /// Reads the thread's turns once the ended turn's steers are all answered,
    /// since a steer the turn refused has to start the next turn before the
    /// agent can report its turn ended.
    fn read_turns_once_steers_answered(&mut self, control: &Control) {
        if matches!(self.phase, Phase::Ending) && !self.client.steering() {
            let thread = self
                .thread
                .as_deref()
                .expect("An agent whose turn ended has a thread");
            self.client.read_turns(control, thread);
            self.phase = Phase::Reading;
        }
    }
}

/// Sends `event` to the harness capability on `control`'s machine.
fn tell_harness(control: &Control, event: AgentEvent) {
    let harness = CapabilityAddress {
        machine: control.instance().id,
        name: <HarnessCapability<CodexModelTranslator> as Capability>::name().to_owned(),
    };
    let message = rmpv::Value::from(event);

    control.send_message(MessageTarget::Capability(harness), message);
}
