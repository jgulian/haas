use std::collections::VecDeque;

use serde::{
    Serialize,
    de::{DeserializeOwned, IgnoredAny},
};
use serde_json::{Value, json};

use super::{
    json_socket::JsonSocket,
    messages::{
        ApprovalPolicy, Capabilities, ClientInfo, DynamicToolCallResponse, DynamicToolOutput,
        DynamicToolSpec, Initialize, RequestId, SandboxMode, ServerMessage, ThreadStart,
        ThreadStarted, TurnEnvironment, TurnInterrupt, TurnStart, UserInput,
    },
};
use crate::{
    domain::{GuestFault, NetworkRelay},
    harness::{open_responses, standard::HarnessFault},
};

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
    pub(super) async fn connect(relay: &NetworkRelay) -> Result<AppServer, GuestFault> {
        let mut app_server = AppServer {
            socket: JsonSocket::connect(relay, PORT, "codex app server").await?,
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

    pub(super) async fn start_thread(
        &mut self,
        tools: &[open_responses::FunctionTool],
    ) -> Result<String, HarnessFault> {
        let dynamic_tools = tools
            .iter()
            .map(|tool| match (&tool.description, &tool.parameters) {
                (Some(description), Some(input_schema)) => Ok(DynamicToolSpec::Function {
                    name: &tool.name,
                    description,
                    input_schema,
                }),
                _ => Err(HarnessFault::Unsupported(format!(
                    "Codex needs a description and parameters for the tool {:?}",
                    tool.name
                ))),
            })
            .collect::<Result<_, _>>()?;
        let thread = ThreadStart {
            approval_policy: ApprovalPolicy::Never,
            sandbox: SandboxMode::DangerFullAccess,
            dynamic_tools,
            environments: Vec::new(),
        };
        let started: ThreadStarted = self.request("thread/start", thread).await?;

        Ok(started.thread.id)
    }

    pub(super) async fn start_turn(
        &mut self,
        thread: &str,
        message: &str,
    ) -> Result<(), GuestFault> {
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

    pub(super) async fn interrupt_turn(
        &mut self,
        thread: &str,
        turn: &str,
    ) -> Result<(), GuestFault> {
        let interrupt = TurnInterrupt {
            thread_id: thread,
            turn_id: turn,
        };
        self.send_request("turn/interrupt", interrupt).await?;

        Ok(())
    }

    pub(super) async fn answer_tool_call(
        &mut self,
        request: RequestId,
        result: &open_responses::FunctionCallOutput,
    ) -> Result<(), GuestFault> {
        let content_items = match &result.output {
            open_responses::Content::Text(text) => vec![DynamicToolOutput::InputText { text }],
            open_responses::Content::Parts(parts) => parts
                .iter()
                .map(|part| match part {
                    open_responses::ContentPart::InputText { text } => {
                        DynamicToolOutput::InputText { text }
                    }
                    other => panic!("Codex's tool answers carry only text, not {other:?}"),
                })
                .collect(),
        };
        let answer = DynamicToolCallResponse {
            content_items,
            success: true,
        };

        self.socket
            .send(json!({"id": request, "result": answer}))
            .await
    }

    async fn request<P: Serialize, R: DeserializeOwned>(
        &mut self,
        method: &str,
        params: P,
    ) -> Result<R, GuestFault> {
        let id = self.send_request(method, params).await?;

        loop {
            let message = self.socket.receive().await?;
            if message.get("method").is_some() || message["id"] != json!(id) {
                self.unread.push_back(message);
                continue;
            }
            if let Some(error) = message.get("error") {
                return Err(GuestFault(format!(
                    "codex app server: {method} failed: {error}"
                )));
            }

            return serde_json::from_value(message["result"].clone()).map_err(|error| {
                GuestFault(format!(
                    "codex app server: A {method} answer we can't read: {error}"
                ))
            });
        }
    }

    async fn send_request<P: Serialize>(
        &mut self,
        method: &str,
        params: P,
    ) -> Result<u64, GuestFault> {
        let id = self.next_request;
        self.next_request += 1;
        self.socket
            .send(json!({"id": id, "method": method, "params": params}))
            .await?;

        Ok(id)
    }

    pub(super) async fn next_message(&mut self) -> Result<ServerMessage, GuestFault> {
        loop {
            let message = match self.unread.pop_front() {
                Some(message) => message,
                None => self.socket.receive().await?,
            };
            if message.get("method").is_none() {
                if let Some(error) = message.get("error") {
                    return Err(GuestFault(format!(
                        "codex app server: A request failed: {error}"
                    )));
                }
                continue;
            }

            return serde_json::from_value(message).map_err(|error| {
                GuestFault(format!(
                    "codex app server: A message we can't read: {error}"
                ))
            });
        }
    }
}
