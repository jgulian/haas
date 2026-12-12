use std::collections::BTreeMap;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::messages::{
    ApprovalPolicy, Capabilities, ClientInfo, Initialize, SandboxMode, ServerMessage, ThreadRead,
    ThreadResume, ThreadStart, TurnEnvironment, TurnInterrupt, TurnStart, TurnSteer, UserInput,
};
use domain::Fault;
use harness::WORKSPACE;
use machine::{Control, MessageTarget};

pub(super) const CHANNEL_NAME: &str = "codex_app_server";

const EXEC_SERVER_ENVIRONMENT: &str = "remote";

/// JSON-RPC client for `codex-app-server` over the `codex_app_server` guest
/// channel. It sends a request without waiting for its answer and remembers the
/// request until [`Client::on_message`] reads the answer. It's plain data,
/// saved with its capability, so an answer that crosses a checkpoint still
/// finds its request.
#[derive(Clone, Default, Serialize, Deserialize)]
pub(super) struct Client {
    /// The ID of the next request.
    next_request: u64,
    /// The requests that haven't been answered, by ID.
    unanswered: BTreeMap<u64, Request>,
}

/// A request to the app server, as the [`Client`] remembers it until it's
/// answered.
#[derive(Clone, Serialize, Deserialize)]
pub(super) enum Request {
    /// `initialize`.
    Initialize,
    /// `thread/start`, answered with a [`super::messages::ThreadStarted`].
    StartThread,
    /// `thread/resume`.
    ResumeThread,
    /// `turn/start`.
    StartTurn,
    /// `turn/steer` with `text`, which is kept so a steer the turn refuses
    /// isn't lost.
    SteerTurn { text: String },
    /// `turn/interrupt`.
    InterruptTurn,
    /// `thread/read`, answered with a [`super::messages::ThreadReadResponse`].
    ReadTurns,
}

/// A message from the app server, as [`Client::on_message`] reads it.
pub(super) enum Incoming {
    /// The answer to `request`: what it returned, or a fault when it failed.
    Answer {
        request: Request,
        result: Result<Value, Fault>,
    },
    /// A notification, like `turn/started`.
    Notification(ServerMessage),
}

impl Client {
    /// Starts Codex's `initialize` / `initialized` JSON-RPC handshake, which
    /// [`Client::on_message`] finishes when it reads the answer.
    pub(super) fn initialize(&mut self, control: &Control) {
        let initialize = Initialize {
            client_info: ClientInfo {
                name: "haas",
                version: env!("CARGO_PKG_VERSION"),
            },
            capabilities: Capabilities {
                experimental_api: true,
            },
        };
        self.request(control, Request::Initialize, "initialize", initialize);
    }

    /// Starts a new Codex thread for `model`.
    pub(super) fn start_thread(&mut self, control: &Control, model: &str) {
        let thread = ThreadStart {
            model,
            approval_policy: ApprovalPolicy::Never,
            sandbox: SandboxMode::DangerFullAccess,
            environments: Vec::new(),
        };
        self.request(control, Request::StartThread, "thread/start", thread);
    }

    /// Resumes an existing Codex `thread`.
    pub(super) fn resume_thread(&mut self, control: &Control, thread: &str) {
        let resume = ThreadResume { thread_id: thread };
        self.request(control, Request::ResumeThread, "thread/resume", resume);
    }

    /// Starts a turn on `thread` with `text`, running its commands in the exec
    /// server.
    pub(super) fn start_turn(&mut self, control: &Control, thread: &str, text: &str) {
        let turn = TurnStart {
            thread_id: thread,
            input: vec![UserInput::Text { text }],
            environments: vec![TurnEnvironment {
                environment_id: EXEC_SERVER_ENVIRONMENT,
                cwd: WORKSPACE,
            }],
        };
        self.request(control, Request::StartTurn, "turn/start", turn);
    }

    /// Adds `text` to `turn`, the running turn on `thread`.
    pub(super) fn steer_turn(&mut self, control: &Control, thread: &str, turn: &str, text: &str) {
        let steer = TurnSteer {
            thread_id: thread,
            input: vec![UserInput::Text { text }],
            expected_turn_id: turn,
        };
        let request = Request::SteerTurn {
            text: text.to_owned(),
        };
        self.request(control, request, "turn/steer", steer);
    }

    /// Interrupts `turn` on `thread`.
    pub(super) fn interrupt_turn(&mut self, control: &Control, thread: &str, turn: &str) {
        let interrupt = TurnInterrupt {
            thread_id: thread,
            turn_id: turn,
        };
        self.request(control, Request::InterruptTurn, "turn/interrupt", interrupt);
    }

    /// Reads `thread`'s turns so far, oldest first.
    pub(super) fn read_turns(&mut self, control: &Control, thread: &str) {
        let read = ThreadRead {
            thread_id: thread,
            include_turns: true,
        };
        self.request(control, Request::ReadTurns, "thread/read", read);
    }

    /// Whether a `turn/steer` is unanswered.
    pub(super) fn steering(&self) -> bool {
        self.unanswered
            .values()
            .any(|request| matches!(request, Request::SteerTurn { .. }))
    }

    /// Reads one JSON-RPC message received from `codex-app-server`. An answer
    /// has to be to an unanswered request, and the answer to `initialize`
    /// is followed by the `initialized` notification, which finishes
    /// Codex's handshake.
    pub(super) fn on_message(
        &mut self,
        control: &Control,
        mut message: Value,
    ) -> Result<Incoming, Fault> {
        if message.get("method").is_some() {
            let notification = serde_json::from_value(message)
                .map_err(|_| Fault::Guest("codex app server: A message we can't read"))?;

            return Ok(Incoming::Notification(notification));
        }

        let request = message["id"]
            .as_u64()
            .and_then(|id| self.unanswered.remove(&id))
            .ok_or(Fault::Guest("codex app server: An answer to no request"))?;
        let result = match message.get("error") {
            Some(_) => Err(Fault::Guest("codex app server: A request failed")),
            None => Ok(message["result"].take()),
        };
        if matches!((&request, &result), (Request::Initialize, Ok(_))) {
            send(control, json!({"method": "initialized"}));
        }

        Ok(Incoming::Answer { request, result })
    }

    /// Sends `method` with `params`, remembering it as `request` until it's
    /// answered.
    fn request(
        &mut self,
        control: &Control,
        request: Request,
        method: &str,
        params: impl Serialize,
    ) {
        let id = self.next_request;
        self.next_request += 1;
        self.unanswered.insert(id, request);

        send(
            control,
            json!({"id": id, "method": method, "params": params}),
        );
    }
}

/// Reads an answer's `result` as a `T`.
pub(super) fn read_result<T: DeserializeOwned>(result: Value) -> Result<T, Fault> {
    serde_json::from_value(result)
        .map_err(|_| Fault::Guest("codex app server: An answer we can't read"))
}

/// Sends `message` to `codex-app-server`.
fn send(control: &Control, message: Value) {
    control.send_message(
        MessageTarget::Channel(CHANNEL_NAME.to_owned()),
        rmpv::Value::from(message.to_string()),
    );
}
