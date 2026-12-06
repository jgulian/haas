use std::{collections::HashMap, sync::Mutex};

use serde::{
    Serialize,
    de::{DeserializeOwned, IgnoredAny},
};
use serde_json::{Value, json};
use tokio::sync::{Mutex as AsyncMutex, mpsc, oneshot};

use super::messages::{
    ApprovalPolicy, Capabilities, ClientInfo, Initialize, SandboxMode, ServerMessage, ThreadRead,
    ThreadReadResponse, ThreadResume, ThreadStart, ThreadStarted, TurnEnvironment, TurnInterrupt,
    TurnStart, UserInput,
};
use domain::Fault;
use harness::WORKSPACE;
use machine::{Control, MessageTarget};

pub(super) const CHANNEL_NAME: &str = "codex_app_server";

const EXEC_SERVER_ENVIRONMENT: &str = "remote";

struct ClientState {
    next_request: u64,
    pending_requests: HashMap<u64, oneshot::Sender<Result<Value, Fault>>>,
}

/// JSON-RPC client for `codex-app-server` over the `codex_app_server` guest channel.
pub(super) struct Client {
    control: Control,
    state: Mutex<ClientState>,
    notifications_tx: mpsc::UnboundedSender<ServerMessage>,
    notifications_rx: AsyncMutex<mpsc::UnboundedReceiver<ServerMessage>>,
}

impl Client {
    pub(super) fn new(control: Control) -> Client {
        let (notifications_tx, notifications_rx) = mpsc::unbounded_channel();

        Client {
            control,
            state: Mutex::new(ClientState {
                next_request: 0,
                pending_requests: HashMap::new(),
            }),
            notifications_tx,
            notifications_rx: AsyncMutex::new(notifications_rx),
        }
    }

    /// Completes Codex's `initialize` / `initialized` JSON-RPC handshake.
    pub(super) async fn initialize(&self) -> Result<(), Fault> {
        let initialize = Initialize {
            client_info: ClientInfo {
                name: "haas",
                version: env!("CARGO_PKG_VERSION"),
            },
            capabilities: Capabilities {
                experimental_api: true,
            },
        };
        self.request::<_, IgnoredAny>("initialize", initialize)
            .await?;
        self.send(json!({"method": "initialized"}));

        Ok(())
    }

    /// Starts a new Codex thread for `model` and returns its thread ID.
    pub(super) async fn start_thread(&self, model: &str) -> Result<String, Fault> {
        let thread = ThreadStart {
            model,
            approval_policy: ApprovalPolicy::Never,
            sandbox: SandboxMode::DangerFullAccess,
            environments: Vec::new(),
        };
        let started: ThreadStarted = self.request("thread/start", thread).await?;

        Ok(started.thread.id)
    }

    /// Resumes an existing Codex `thread`.
    pub(super) async fn resume_thread(&self, thread: &str) -> Result<(), Fault> {
        let resume = ThreadResume { thread_id: thread };
        self.request::<_, IgnoredAny>("thread/resume", resume)
            .await?;

        Ok(())
    }

    /// Starts a turn on `thread` with `message`.
    pub(super) fn start_turn(&self, thread: &str, message: &str) {
        let turn = TurnStart {
            thread_id: thread,
            input: vec![UserInput::Text { text: message }],
            environments: vec![TurnEnvironment {
                environment_id: EXEC_SERVER_ENVIRONMENT,
                cwd: WORKSPACE,
            }],
        };
        self.send_request("turn/start", turn);
    }

    /// Reads `thread`'s turns so far, oldest first.
    pub(super) async fn read_turns(&self, thread: &str) -> Result<Vec<Value>, Fault> {
        let read = ThreadRead {
            thread_id: thread,
            include_turns: true,
        };
        let response: ThreadReadResponse = self.request("thread/read", read).await?;

        Ok(response.thread.turns)
    }

    /// Interrupts `turn` on `thread`.
    pub(super) fn interrupt_turn(&self, thread: &str, turn: &str) {
        let interrupt = TurnInterrupt {
            thread_id: thread,
            turn_id: turn,
        };
        self.send_request("turn/interrupt", interrupt);
    }

    /// Returns the next server notification (`turn/started`, `turn/completed`, etc.).
    pub(super) async fn next_message(&self) -> Result<ServerMessage, Fault> {
        self.notifications_rx
            .lock()
            .await
            .recv()
            .await
            .ok_or(Fault::Guest("codex app server: The channel ended"))
    }

    /// Routes one JSON-RPC message received from `app_server.py`.
    pub(super) fn on_message(&self, message: Value) -> Result<(), Fault> {
        if message.get("method").is_none() {
            let reply_id = message["id"].as_u64();
            let failed = message.get("error").is_some();
            let waiter = reply_id.and_then(|id| {
                self.state
                    .lock()
                    .unwrap()
                    .pending_requests
                    .remove(&id)
            });
            if let Some(waiter) = waiter {
                let answer = if failed {
                    Err(Fault::Guest("codex app server: A request failed"))
                } else {
                    Ok(message["result"].clone())
                };
                let _ = waiter.send(answer);
            } else if failed {
                return Err(Fault::Guest("codex app server: A request failed"));
            }

            return Ok(());
        }

        let notification: ServerMessage = serde_json::from_value(message)
            .map_err(|_| Fault::Guest("codex app server: A message we can't read"))?;
        let _ = self.notifications_tx.send(notification);

        Ok(())
    }

    async fn request<P: Serialize, R: DeserializeOwned>(
        &self,
        method: &str,
        params: P,
    ) -> Result<R, Fault> {
        let (id, reply) = {
            let mut state = self.state.lock().unwrap();
            let id = state.next_id();
            let (tx, rx) = oneshot::channel();
            state.pending_requests.insert(id, tx);
            (id, rx)
        };
        self.send(json!({"id": id, "method": method, "params": params}));

        let result = reply
            .await
            .map_err(|_| Fault::Guest("codex app server: The channel ended"))??;

        serde_json::from_value(result)
            .map_err(|_| Fault::Guest("codex app server: An answer we can't read"))
    }

    fn send_request<P: Serialize>(&self, method: &str, params: P) {
        let id = self.state.lock().unwrap().next_id();
        self.send(json!({"id": id, "method": method, "params": params}));
    }

    fn send(&self, message: Value) {
        self.control.send_message(
            MessageTarget::Channel(CHANNEL_NAME.to_owned()),
            rmpv::Value::from(message.to_string()),
        );
    }
}

impl ClientState {
    fn next_id(&mut self) -> u64 {
        let id = self.next_request;
        self.next_request += 1;

        id
    }
}
