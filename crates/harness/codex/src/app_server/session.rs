use std::collections::VecDeque;
use std::mem;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::client::{Client, Incoming, Request, read_result};
use super::connection::Connection;
use super::messages::{ServerMessage, ThreadReadResponse, ThreadStarted};
use domain::Fault;
use harness::UserMessage;
use open_responses::Item;

/// The host's side of the agent's Codex session: its thread, the [`Client`] of
/// the app server in the guest, and the turn running there. It's driven by
/// events, one at a time, and never waits for the guest within one, so the
/// capability's hooks can hand it each event as it comes. It's plain data,
/// saved whole between events.
#[derive(Clone, Default, Serialize, Deserialize)]
pub(super) struct Session {
    /// The Codex thread the agent works in, which the first boot starts.
    thread: Option<String>,
    /// Whether a turn has started on the thread. Codex can't read a thread's
    /// turns before.
    had_turn: bool,
    /// The client on the last connection to the app server.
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
}

/// What a message from the app server meant for the agent.
pub(super) enum SessionEvent {
    /// The agent can be given user messages. It's once after each boot.
    Ready,
    /// The agent has no turn running any more, and no message waiting to start
    /// one.
    TurnEnded,
    /// The answer to [`Session::read_history`]: the agent's finished items so
    /// far, oldest first, or `None` when Codex refused.
    HistoryRead(Option<Vec<Item>>),
}

impl Session {
    /// A boot launched the app server, a new process without the thread.
    pub(super) fn on_boot(&mut self) {
        self.phase = Phase::Opening;
    }

    /// Whether the app server's thread isn't open yet since the boot.
    pub(super) fn opening(&self) -> bool {
        matches!(self.phase, Phase::Opening)
    }

    /// Starts over on `connection`, a new one to the app server: the client
    /// initializes it, and the thread is opened on it when it's initialized.
    /// After a restore, the agent goes on in the turn it was in once the thread
    /// is open, given that the session was saved [settled](Self::settled).
    pub(super) fn on_connect(&mut self, connection: &Connection, has_workspace: bool) {
        self.client = Client::new(has_workspace);
        self.client.initialize(connection);
    }

    /// Asks the app server for the agent's history, which a later
    /// [`SessionEvent::HistoryRead`] gives. Gives whether it did: there's no
    /// history to ask for before the first turn, or while the thread is opening
    /// after a boot, before which the app server has no thread.
    pub(super) fn read_history(&mut self, connection: &Connection) -> bool {
        let Some(thread) = &self.thread else {
            return false;
        };
        if !self.had_turn || self.opening() {
            return false;
        }
        self.client.read_turns(connection, thread);

        true
    }

    /// Whether nothing the host knows of the agent would be lost with the
    /// connection: every request is answered, and no turn is starting, which
    /// only `turn/started` gives the ID of.
    pub(super) fn settled(&self) -> bool {
        self.client.answered() && !matches!(self.phase, Phase::Starting)
    }

    /// Whether a turn is running, or starting or ending.
    pub(super) fn in_turn(&self) -> bool {
        !matches!(self.phase, Phase::Opening | Phase::Idle)
    }

    /// Takes a user message for the agent. It's handed to the turn now if
    /// the turn takes messages, and after the messages that came before it.
    pub(super) fn on_user_message(&mut self, connection: &Connection, message: UserMessage) {
        self.waiting.push_back(message);
        self.hand_over_waiting(connection);
    }

    /// Takes one JSON-RPC message from the app server, read by
    /// [`Client::on_message`].
    pub(super) fn on_app_server_message(
        &mut self,
        connection: &Connection,
        model: &str,
        message: Value,
    ) -> Result<Option<SessionEvent>, Fault> {
        match self.client.on_message(connection, message)? {
            Incoming::Answer { request, result } => {
                self.on_answer(connection, model, request, result)
            }
            Incoming::Notification(notification) => {
                Ok(self.on_notification(connection, notification))
            }
        }
    }

    /// Moves on when the app server answers `request`. An opened thread makes
    /// the agent ready after a boot, and a steer the turn refused waits for the
    /// next turn.
    fn on_answer(
        &mut self,
        connection: &Connection,
        model: &str,
        request: Request,
        result: Result<Value, Fault>,
    ) -> Result<Option<SessionEvent>, Fault> {
        match request {
            Request::Initialize => {
                result?;
                match &self.thread {
                    Some(thread) => self.client.resume_thread(connection, thread),
                    None => self.client.start_thread(connection, model),
                }

                Ok(None)
            }
            Request::StartThread => {
                let started: ThreadStarted = read_result(result?)?;
                self.thread = Some(started.thread.id);

                Ok(Some(self.become_ready(connection)))
            }
            Request::ResumeThread => {
                let resumed: ThreadReadResponse = read_result(result?)?;
                if self.opening() {
                    return Ok(Some(self.become_ready(connection)));
                }

                Ok(self.rejoin_turn(connection, &resumed))
            }
            Request::StartTurn => {
                result?;

                Ok(None)
            }
            Request::SteerTurn { text } => {
                if result.is_err() {
                    self.refused.push(text);
                    self.phase = match mem::take(&mut self.phase) {
                        Phase::Running { turn } => Phase::Stopping { turn },
                        phase => phase,
                    };
                }

                Ok(self.end_turn_once_steers_answered(connection))
            }
            Request::InterruptTurn => Ok(None),
            Request::ReadTurns => {
                let history = match result {
                    Ok(answer) => Some(read_result::<ThreadReadResponse>(answer)?.into_history()),
                    Err(_) => None,
                };

                Ok(Some(SessionEvent::HistoryRead(history)))
            }
        }
    }

    /// Follows the turn the agent started: it runs from `turn/started`, and
    /// ends at `turn/completed`, whether it finished or was interrupted.
    fn on_notification(
        &mut self,
        connection: &Connection,
        notification: ServerMessage,
    ) -> Option<SessionEvent> {
        match notification {
            ServerMessage::TurnStarted { params } => {
                if matches!(self.phase, Phase::Starting) {
                    self.phase = Phase::Running {
                        turn: params.turn.id,
                    };
                    self.had_turn = true;
                    self.hand_over_waiting(connection);
                }

                None
            }
            ServerMessage::TurnCompleted => {
                if matches!(
                    self.phase,
                    Phase::Starting | Phase::Running { .. } | Phase::Stopping { .. }
                ) {
                    self.phase = Phase::Ending;
                }

                self.end_turn_once_steers_answered(connection)
            }
            ServerMessage::Unhandled => None,
        }
    }

    /// Goes on after a restore, whose app server `resumed` the thread. A turn
    /// that ended while nothing was connected to hear of it ends now, and
    /// otherwise the messages that waited for the thread are handed over.
    fn rejoin_turn(
        &mut self,
        connection: &Connection,
        resumed: &ThreadReadResponse,
    ) -> Option<SessionEvent> {
        if let Phase::Running { turn } | Phase::Stopping { turn } = &self.phase
            && !resumed.runs(turn)
        {
            self.phase = Phase::Ending;

            return self.end_turn_once_steers_answered(connection);
        }
        self.hand_over_waiting(connection);

        None
    }

    /// Makes the agent, whose thread is open, ready, and hands over the messages
    /// that waited for the thread.
    fn become_ready(&mut self, connection: &Connection) -> SessionEvent {
        self.phase = Phase::Idle;
        self.hand_over_waiting(connection);

        SessionEvent::Ready
    }

    /// Hands the waiting messages, oldest first, to the turn for as long as it
    /// takes them, once the thread is open on the connection. An idle agent starts a turn with a steer and drops an
    /// interrupt. A running turn is steered or interrupted. Interrupting
    /// waits for `turn/started`, before which Codex has no turn to
    /// interrupt.
    fn hand_over_waiting(&mut self, connection: &Connection) {
        while !self.client.opening_thread()
            && matches!(self.phase, Phase::Idle | Phase::Running { .. })
            && let Some(message) = self.waiting.pop_front()
        {
            let thread = self
                .thread
                .as_deref()
                .expect("An idle or running agent has a thread");
            match (self.phase.clone(), message) {
                (Phase::Idle, UserMessage::Steer { text }) => {
                    self.client.start_turn(connection, thread, &text);
                    self.phase = Phase::Starting;
                }
                (Phase::Idle, UserMessage::Interrupt) => {}
                (Phase::Running { turn }, UserMessage::Steer { text }) => {
                    self.client.steer_turn(connection, thread, &turn, &text);
                }
                (Phase::Running { turn }, UserMessage::Interrupt) => {
                    self.client.interrupt_turn(connection, thread, &turn);
                    self.phase = Phase::Stopping { turn };
                }
                _ => unreachable!("Only an idle agent or a running turn takes messages"),
            }
        }
    }

    /// Ends the turn once Codex ended it and its steers are all answered, since
    /// a steer the turn refused has to start the next turn. The refused steers
    /// and the waiting messages are handed over, and the agent's turn ended if
    /// none starts a turn.
    fn end_turn_once_steers_answered(&mut self, connection: &Connection) -> Option<SessionEvent> {
        if !matches!(self.phase, Phase::Ending) || self.client.steering() {
            return None;
        }

        self.phase = Phase::Idle;
        for text in self.refused.drain(..).rev() {
            self.waiting.push_front(UserMessage::Steer { text });
        }
        self.hand_over_waiting(connection);

        matches!(self.phase, Phase::Idle).then_some(SessionEvent::TurnEnded)
    }
}
