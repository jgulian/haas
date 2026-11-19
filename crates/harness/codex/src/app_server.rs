use std::collections::VecDeque;

use serde::{
    Serialize,
    de::{DeserializeOwned, IgnoredAny},
};
use serde_json::{Value, json};

use super::{
    json_socket::JsonSocket,
    messages::{
        ApprovalPolicy, Capabilities, ClientInfo, Initialize, SandboxMode, ServerMessage,
        ThreadRead, ThreadReadResponse, ThreadResume, ThreadStart, ThreadStarted, TurnEnvironment,
        TurnInterrupt, TurnStart, UserInput,
    },
};
use domain::Fault;
use network_relay::NetworkRelay;

pub(super) const PORT: u16 = 4500;

const EXEC_SERVER_ENVIRONMENT: &str = "remote";

// TODO: remove when we have official workspace
const EXEC_SERVER_CWD: &str = "/";

pub(super) struct AppServer {
    socket: JsonSocket,
    next_request: u64,
    unread: VecDeque<Value>,
}

impl AppServer {
    pub(super) async fn connect(relay: &NetworkRelay) -> Result<AppServer, Fault> {
        let mut app_server = AppServer {
            socket: JsonSocket::connect(relay, PORT).await?,
            next_request: 0,
            unread: VecDeque::new(),
        };
        let initialize = Initialize {
            client_info: ClientInfo {
                name: "haas",
                version: env!("CARGO_PKG_VERSION"),
            },
            capabilities: Capabilities {
                experimental_api: true,
            },
        };
        app_server
            .request::<_, IgnoredAny>("initialize", initialize)
            .await?;
        app_server
            .socket
            .send(json!({"method": "initialized"}))
            .await?;

        Ok(app_server)
    }

    pub(super) async fn start_thread(&mut self, model: &str) -> Result<String, Fault> {
        let thread = ThreadStart {
            model,
            approval_policy: ApprovalPolicy::Never,
            sandbox: SandboxMode::DangerFullAccess,
            environments: Vec::new(),
        };
        let started: ThreadStarted = self.request("thread/start", thread).await?;

        Ok(started.thread.id)
    }

    pub(super) async fn resume_thread(&mut self, thread: &str) -> Result<(), Fault> {
        let resume = ThreadResume { thread_id: thread };
        self.request::<_, IgnoredAny>("thread/resume", resume)
            .await?;

        Ok(())
    }

    pub(super) async fn start_turn(&mut self, thread: &str, message: &str) -> Result<(), Fault> {
        let turn = TurnStart {
            thread_id: thread,
            input: vec![UserInput::Text { text: message }],
            environments: vec![TurnEnvironment {
                environment_id: EXEC_SERVER_ENVIRONMENT,
                cwd: EXEC_SERVER_CWD,
            }],
        };
        self.send_request("turn/start", turn).await?;

        Ok(())
    }

    /// `thread`'s turns so far, oldest first, as the app server's `thread/read` gives them.
    pub(super) async fn read_turns(&mut self, thread: &str) -> Result<Vec<Value>, Fault> {
        let read = ThreadRead {
            thread_id: thread,
            include_turns: true,
        };
        let response: ThreadReadResponse = self.request("thread/read", read).await?;

        Ok(response.thread.turns)
    }

    pub(super) async fn interrupt_turn(&mut self, thread: &str, turn: &str) -> Result<(), Fault> {
        let interrupt = TurnInterrupt {
            thread_id: thread,
            turn_id: turn,
        };
        self.send_request("turn/interrupt", interrupt).await?;

        Ok(())
    }

    async fn request<P: Serialize, R: DeserializeOwned>(
        &mut self,
        method: &str,
        params: P,
    ) -> Result<R, Fault> {
        let id = self.send_request(method, params).await?;

        loop {
            let message = self.socket.receive().await?;
            if message.get("method").is_some() || message["id"] != json!(id) {
                self.unread.push_back(message);
                continue;
            }
            if message.get("error").is_some() {
                return Err(Fault::Guest("codex app server: A request failed"));
            }

            return serde_json::from_value(message["result"].clone())
                .map_err(|_| Fault::Guest("codex app server: An answer we can't read"));
        }
    }

    async fn send_request<P: Serialize>(&mut self, method: &str, params: P) -> Result<u64, Fault> {
        let id = self.next_request;
        self.next_request += 1;
        self.socket
            .send(json!({"id": id, "method": method, "params": params}))
            .await?;

        Ok(id)
    }

    pub(super) async fn next_message(&mut self) -> Result<ServerMessage, Fault> {
        loop {
            let message = match self.unread.pop_front() {
                Some(message) => message,
                None => self.socket.receive().await?,
            };
            if message.get("method").is_none() {
                if message.get("error").is_some() {
                    return Err(Fault::Guest("codex app server: A request failed"));
                }
                continue;
            }

            return serde_json::from_value(message)
                .map_err(|_| Fault::Guest("codex app server: A message we can't read"));
        }
    }
}
