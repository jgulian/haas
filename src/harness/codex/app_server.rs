use std::collections::VecDeque;

use futures_util::{SinkExt, StreamExt};
use serde::{
    Serialize,
    de::{DeserializeOwned, IgnoredAny},
};
use serde_json::{Value, json};
use tokio_tungstenite::{WebSocketStream, client_async, tungstenite::Message};

use super::messages::{
    ApprovalPolicy, Capabilities, ClientInfo, DynamicToolCallResponse, DynamicToolOutput,
    DynamicToolSpec, Initialize, RequestId, ServerMessage, ThreadStart, ThreadStarted,
    TurnInterrupt, TurnStart, TurnStarted, UserInput,
};
use crate::{
    domain::{GuestCommand, GuestFault, GuestShell, NetworkRelay, RelayStream},
    harness::{open_responses, standard::HarnessFault},
};

const HOME: &str = "/opt/haas/codex";

const PORT: u16 = 4500;

pub(super) struct AppServer {
    socket: WebSocketStream<RelayStream>,
    next_request: u64,
    unread: VecDeque<Value>,
}

impl AppServer {
    pub(super) async fn start(
        shell: &mut dyn GuestShell,
        relay: &NetworkRelay,
    ) -> Result<AppServer, GuestFault> {
        let program = include_str!("app_server.py");
        shell
            .write(&format!("{HOME}/app_server.py"), program.as_bytes())
            .await?;
        let launch = GuestCommand::new(&[
            "sh",
            "-c",
            r#"python3 -B "$0/app_server.py" "$@" </dev/null"#,
            HOME,
            "env",
            &format!("CODEX_HOME={HOME}"),
            "CODEX_EXEC_SERVER_URL=ws://127.0.0.1:8080/exec",
            "/usr/local/bin/codex-app-server",
            "--listen",
            &format!("ws://127.0.0.1:{PORT}"),
            "-c",
            r#"model_provider="haas""#,
            "-c",
            r#"model_providers.haas={ name = "haas", base_url = "http://127.0.0.1:8080/v1", wire_api = "responses" }"#,
        ]);
        shell.run(&launch).await?.succeeded(&launch)?;

        let mut app_server = AppServer::connect(relay).await?;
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
        app_server.send(json!({"method": "initialized"})).await?;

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
            dynamic_tools,
        };
        let started: ThreadStarted = self.request("thread/start", thread).await?;

        Ok(started.thread.id)
    }

    pub(super) async fn start_turn(
        &mut self,
        thread: &str,
        message: &str,
    ) -> Result<String, GuestFault> {
        let turn = TurnStart {
            thread_id: thread,
            input: vec![UserInput::Text { text: message }],
        };
        let started: TurnStarted = self.request("turn/start", turn).await?;

        Ok(started.turn.id)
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
        self.request::<_, IgnoredAny>("turn/interrupt", interrupt)
            .await?;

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

        self.send(json!({"id": request, "result": answer})).await
    }

    async fn request<P: Serialize, R: DeserializeOwned>(
        &mut self,
        method: &str,
        params: P,
    ) -> Result<R, GuestFault> {
        let id = self.next_request;
        self.next_request += 1;
        self.send(json!({"id": id, "method": method, "params": params}))
            .await?;

        loop {
            let message = self.receive().await?;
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

    pub(super) async fn next_message(&mut self) -> Result<ServerMessage, GuestFault> {
        let message = match self.unread.pop_front() {
            Some(message) => message,
            None => self.receive().await?,
        };

        serde_json::from_value(message).map_err(|error| {
            GuestFault(format!(
                "codex app server: A message we can't read: {error}"
            ))
        })
    }

    async fn connect(relay: &NetworkRelay) -> Result<AppServer, GuestFault> {
        let url = format!("ws://127.0.0.1:{PORT}");
        let (socket, _) = client_async(url, relay.connect(PORT))
            .await
            .map_err(|error| {
                GuestFault(format!(
                    "codex app server: The WebSocket handshake failed: {error}"
                ))
            })?;

        Ok(AppServer {
            socket,
            next_request: 0,
            unread: VecDeque::new(),
        })
    }

    async fn send(&mut self, message: Value) -> Result<(), GuestFault> {
        self.socket
            .send(Message::text(message.to_string()))
            .await
            .map_err(|error| {
                GuestFault(format!(
                    "codex app server: A message couldn't be sent: {error}"
                ))
            })
    }

    async fn receive(&mut self) -> Result<Value, GuestFault> {
        loop {
            let message = self
                .socket
                .next()
                .await
                .ok_or_else(|| GuestFault("codex app server: The connection closed".into()))?
                .map_err(|error| {
                    GuestFault(format!("codex app server: The connection broke: {error}"))
                })?;
            match message {
                Message::Text(text) => {
                    return serde_json::from_str(&text).map_err(|error| {
                        GuestFault(format!(
                            "codex app server: A message that isn't JSON: {error}"
                        ))
                    });
                }
                Message::Ping(_) | Message::Pong(_) => {}
                other => {
                    return Err(GuestFault(format!(
                        "codex app server: A message that isn't text: {other:?}"
                    )));
                }
            }
        }
    }
}
